package failover

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/metrics"
	"github.com/Syuam/failover-gw/internal/quality"
)

const maxBody = 32 << 20

// ErrWindow is the cancel cause of a hop that stayed silent past its
// pre-output window.
var ErrWindow = errors.New("pre-output window expired")

// errPreHeader marks a transport-level failure before any response header
// arrived — connection refused, reset mid-handshake, half-open pooled
// connection dying on write. These are cheap (milliseconds) and frequently
// transient, the only network class worth an immediate same-upstream retry.
var errPreHeader = errors.New("transport failed before response headers")

// Local adapter errors may also have status 400. Only an actual HTTP
// response from the supplier may trigger status-based failover.
type upstreamStatus int

func (s upstreamStatus) Error() string { return fmt.Sprintf("upstream status %d", int(s)) }

func canSwitchUpstream(err error) bool {
	var status upstreamStatus
	return (errors.As(err, &status) && status >= 400 && status < 600) ||
		(errors.Is(err, errPreHeader) && errors.Is(err, syscall.ECONNREFUSED))
}

// errLineTooLong marks a single upstream SSE line beyond the safety cap.
var errLineTooLong = errors.New("upstream stream line exceeds 4MB cap")

// retryAfterStash carries the Retry-After hint from one attempt to the hop
// retry loop; it is scoped to a single hop so concurrent requests never race.
type retryAfterStash struct{ d time.Duration }

// set records the upstream's Retry-After header (integer-seconds form; the
// HTTP-date form is deliberately ignored since sub-minute precision is what
// matters here and virtually all LLM providers emit the integer form).
func (s *retryAfterStash) set(header string) {
	if header == "" {
		return
	}
	if secs, err := strconv.Atoi(strings.TrimSpace(header)); err == nil && secs >= 0 {
		s.d = time.Duration(secs) * time.Second
	}
}

// take returns the recorded hint and clears it for the next attempt.
func (s *retryAfterStash) take() time.Duration {
	d := s.d
	s.d = 0
	return d
}

type hopOutcome int

const (
	outcomeError hopOutcome = iota
	outcomeWindow
	outcomeEmpty
	outcomeDelivered
	outcomeInterrupted
	outcomeClientGone
)

func (o hopOutcome) String() string {
	switch o {
	case outcomeWindow:
		return "window"
	case outcomeEmpty:
		return "empty"
	case outcomeInterrupted:
		return "interrupted"
	case outcomeDelivered:
		return "delivered"
	case outcomeClientGone:
		return "client_gone"
	default:
		return "error"
	}
}

type candidate struct {
	healthKey                string
	stall                    time.Duration
	outputStall, secondLimit time.Duration
	target                   config.Target
	up                       config.Upstream
	breakerOff               bool // explicit per-key/model/channel override
	probe                    bool // fail-open probe when every candidate is cooling
}

type Engine struct {
	sharedGate  *admissionGate
	sharedSpool *replayStore
	windows     windows
	audit       *quality.Store
	errorDB     *sql.DB
	gate        admissionGate
	spool       replayStore
	routeKeys   *keyStats
	cfg         *config.Config
	client      *http.Client
	health      *Health
	metrics     *metrics.Registry
	stats       *upstreamStats
	sticky      *stickyMap
	homes       HomeStore
	log         *slog.Logger
	events      *eventLog
	// store, when non-nil, receives every state mutation write-through so
	// Redis mirrors memory in real time — restarts hydrate exact evidence
	// instead of a seconds-stale snapshot. Writes are fire-and-logged:
	// memory stays authoritative, a dead Redis never blocks traffic.
	store    StateWriter
	keys     *keyStore
	keyStats *keyStats
	ts       *tsSampler
}

// StateWriter is the minimal persistence surface the engine needs.
type StateWriter interface {
	WriteHealthFail(upstream string, fails int, coolingUntil time.Time, ttl time.Duration)
	WriteHealthSuccess(upstream string)
	WriteStickyHome(seed uint64, upstream string, ttl time.Duration)
	WriteStickyBetray(seed uint64, upstream string, expiresAt time.Time, ttl time.Duration)
	WriteStickyForgive(seed uint64, upstream string, ttl time.Duration)
	WriteStats(upstream string, sr, ttft float64, n uint64, lastObs time.Time, ttl time.Duration)
}

func NewEngine(cfg *config.Config, client *http.Client, health *Health, reg *metrics.Registry, log *slog.Logger) *Engine {
	if client == nil {
		client = &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
				ForceAttemptHTTP2:   true,
				MaxIdleConns:        max(200, cfg.LargeConcurrency),
				MaxIdleConnsPerHost: max(32, min(512, cfg.LargeConcurrency)),
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}
	if log == nil {
		log = slog.Default()
	}
	eng := &Engine{cfg: cfg, client: client, health: health, metrics: reg, stats: newUpstreamStats(cfg.EvidenceHalfLife.D()), sticky: newStickyMap(cfg.StickyTTL.D()), log: log, events: newEventLog(512),
		routeKeys: newKeyStats(cfg.EvidenceHalfLife.D()), keys: newKeyStore(), keyStats: newKeyStats(cfg.EvidenceHalfLife.D()),
		ts: newTsSampler(10*time.Second, 360)}
	if cfg.SpoolDir != "" {
		eng.spool.workers = make(chan struct{}, cfg.SpoolWorkers)
	}
	return eng
}

func (e *Engine) Health() *Health { return e.health }

// SetStateWriter attaches the write-through persistence target.
func (e *Engine) SetStateWriter(w StateWriter) { e.store = w }

// Events exposes the event log for the admin API.
func (e *Engine) Events() *eventLog { return e.events }

// Keys exposes the credential store for the admin API.
func (e *Engine) Keys() *keyStore { return e.keys }

// KeyStats exposes per-key evidence.
func (e *Engine) KeyStats() *keyStats { return e.keyStats }

// UpstreamView is one upstream's admin-dashboard projection.
type UpstreamView struct {
	Name        string  `json:"name"`
	Kind        string  `json:"kind"`
	BaseURL     string  `json:"base_url"`
	Health      string  `json:"health"`
	SuccessRate float64 `json:"success_rate"`
	TTFT        float64 `json:"ttft_seconds"`
	Composite   float64 `json:"composite_score"`
	HasEvidence bool    `json:"has_evidence"`
}

// AdminUpstreams projects every configured upstream with health + evidence.
func (e *Engine) AdminUpstreams() []UpstreamView {
	out := make([]UpstreamView, 0, len(e.cfg.Upstreams))
	snap := e.health.Snapshot(time.Now())
	statsSnap := e.stats.Snapshot()
	for _, u := range e.cfg.Upstreams {
		health := "ok"
		prefix := e.breakerKey(config.Target{Upstream: u.Name})
		for key, state := range snap {
			if strings.HasPrefix(key, prefix) && state != "ok" {
				health = "partial: " + strings.TrimPrefix(key, prefix) + " " + state
				break
			}
		}
		v := UpstreamView{Name: u.Name, Kind: u.Kind, BaseURL: u.BaseURL, Health: health}
		if sc, ok := statsSnap[u.Name]; ok {
			v.SuccessRate = sc[0]
			v.TTFT = sc[1]
			v.Composite = e.stats.CompositeScore(u.Name)
			v.HasEvidence = true
		} else {
			v.SuccessRate = 1
			v.Composite = 1
		}
		out = append(out, v)
	}
	return out
}

// ModelView is one configured model's binding list with effective ranks.
type ModelView struct {
	Candidates []TargetView `json:"candidates,omitempty"`
	Effort     string       `json:"effort,omitempty"`
	Base       string       `json:"base,omitempty"`
	Model      string       `json:"model"`
	Targets    []TargetView `json:"targets"`
}

type TargetView struct {
	Source      string  `json:"source,omitempty"`
	Inactive    bool    `json:"inactive,omitempty"`
	WireModel   string  `json:"wire_model,omitempty"`
	Effort      string  `json:"effort,omitempty"`
	Upstream    string  `json:"upstream"`
	Model       string  `json:"model"`
	Priority    int     `json:"priority"`
	EffRank     float64 `json:"effective_rank"`
	SuccessRate float64 `json:"success_rate"`
}

// AdminModels projects the model routing table with live effective ranks.
func (e *Engine) AdminModels() []ModelView {
	out := make([]ModelView, 0, len(e.cfg.Models))
	for _, name := range e.cfg.ModelNames() {
		mv := ModelView{Model: name, Candidates: e.candidates(name)}
		mv.Base, mv.Effort = splitEffort(name)
		for _, t := range e.cfg.Targets(name) {
			wire, level := wireMapping(name, t.Model)
			mv.Targets = append(mv.Targets, TargetView{WireModel: wire, Effort: level,
				Upstream: t.Upstream, Model: t.Model, Priority: t.Priority,
				EffRank:     float64(t.Priority) + e.cfg.PriorityWeight*e.stats.SR(e.breakerKey(t)),
				SuccessRate: e.stats.SR(e.breakerKey(t)),
			})
		}
		out = append(out, mv)
	}
	return out
}

// StickyView is one remembered conversation for the dashboard.
type StickyView struct {
	Seed     uint64   `json:"seed"`
	Home     string   `json:"home"`
	Betrayed []string `json:"betrayed,omitempty"`
	HomeTTL  float64  `json:"home_ttl_seconds"`
}

// statsSnapshotMap returns current per-upstream success rates for sampling.
func (e *Engine) statsSnapshotMap() map[string]float64 {
	out := map[string]float64{}
	for _, u := range e.cfg.Upstreams {
		out[u.Name] = e.stats.SR(u.Name)
	}
	return out
}

// AdminSeries returns the rolling time series for charts.
func (e *Engine) AdminSeries(max int) []TimeSeriesBucket {
	return e.ts.series(max)
}

// AdminChain reconstructs one request's hop chain by correlation id.
func (e *Engine) AdminChain(reqID string) []Event {
	out := []Event{}
	for _, ev := range e.Events().Recent(512) {
		if ev.Req == reqID {
			out = append(out, ev)
		}
	}
	return out
}

// AdminSticky lists live sticky memories.
func (e *Engine) AdminSticky() []StickyView {
	return e.sticky.adminList(time.Now())
}

// AdminKeyMatrix builds the key×upstream success/priority matrix.
func (e *Engine) AdminKeyMatrix() []KeyMatrixRow {
	rows := []KeyMatrixRow{}
	for _, k := range e.keys.List() {
		row := KeyMatrixRow{Key: maskKey(k.ID), Name: k.Name}
		for _, u := range e.cfg.Upstreams {
			cell := KeyUpstreamCell{Upstream: u.Name, Allowed: k.allows(u.Name)}
			if sr, ok := e.keyStats.sr(k.ID, u.Name); ok {
				cell.SuccessRate = sr
				cell.HasEvidence = true
			} else {
				cell.SuccessRate = e.stats.SR(u.Name)
			}
			cell.EffRank = 0
			// effective rank needs the model binding's priority; use the best
			// (highest) priority this upstream has across models as the scale
			bestPrio := 0
			for _, targets := range e.cfg.Models {
				for _, t := range targets {
					if t.Upstream == u.Name && t.Priority > bestPrio {
						bestPrio = t.Priority
					}
				}
			}
			cell.EffRank = float64(bestPrio) + e.cfg.PriorityWeight*cell.SuccessRate
			row.Upstreams = append(row.Upstreams, cell)
		}
		rows = append(rows, row)
	}
	return rows
}

// maskKey renders a token for display: prefix + last 4.
func maskKey(id string) string {
	if len(id) <= 12 {
		return id
	}
	return id[:8] + "…" + id[len(id)-4:]
}

// StateReader is what hydration needs from the persistence backend.
type StateReader interface {
	HealthScan() ([]HealthExport, error)
	StickyScan() ([]StickyExport, error)
	StatsScanAll() ([]StatsExport, error)
}

// HydrateFrom loads live persisted state into memory at startup. Returns the
// number of entries restored across all stores.
func (e *Engine) HydrateFrom(r StateReader) int {
	now := time.Now()
	total := 0
	if items, err := r.HealthScan(); err == nil && len(items) > 0 {
		e.health.Import(items, now)
		total += len(items)
	}
	if items, err := r.StickyScan(); err == nil && len(items) > 0 {
		e.sticky.Import(items, now)
		total += len(items)
	}
	if items, err := r.StatsScanAll(); err == nil && len(items) > 0 {
		e.stats.Import(items, now)
		total += len(items)
	}
	return total
}

// failTTL is how long health evidence may idle in Redis before expiring.
func (e *Engine) failTTL() time.Duration {
	if d := e.cfg.CooldownMax.D() * 4; d > 30*time.Minute {
		return d
	}
	return 30 * time.Minute
}

// statsTTL bounds how long measured evidence may idle in Redis.
func (e *Engine) statsTTL() time.Duration { return 24 * time.Hour }

// ServeHTTP handles POST /v1/chat/completions.
func (e *Engine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	callerID, authed := e.callerKey(r)
	if !authed {
		writeError(w, http.StatusUnauthorized, "invalid gateway key")
		return
	}
	if r.ContentLength > maxRequest && !(e.cfg.StatusOrRefusedOnly && e.cfg.SpoolDir != "") {
		writeError(w, 413, "request body too large")
		return
	}
	arrival := time.Now()
	policy := e.windows.current.Load()
	lease := e.acquire(r.Context(), r.ContentLength)
	if lease == nil {
		if r.Context().Err() == nil {
			capacityError(w)
		}
		return
	}
	defer e.release(lease)
	var body []byte
	var err error
	var file *replayFile
	if lease.large != 0 && e.cfg.SpoolDir != "" {
		file, err = e.capture(r)
		if err != nil {
			if r.Context().Err() == nil {
				captureError(w, err)
			}
			return
		}
		defer file.commit()
		select {
		case e.spool.workers <- struct{}{}:
		case <-r.Context().Done():
			return
		}
		func() {
			defer func() { <-e.spool.workers }()
			if !e.cfg.StatusOrRefusedOnly || file.size <= largeThreshold {
				body, err = file.decode(r)
				return
			}
			body, err = file.pooledBody()
			// Only older cross-protocol Chat routes require the in-memory translator.
			if err == nil && r.URL.Path == "/v1/chat/completions" && file.size <= maxRequest && e.needsChatTranslation(body) {
				diskBody, diskParts := body, file.parts
				body, err = file.decode(r)
				if err == errEnvelope {
					body, file.parts, err = diskBody, diskParts, nil
				}
			}
		}()
		if err != nil {
			captureError(w, err)
			return
		}
	} else {
		body, err = readRequest(r)
	}
	if err == nil && lease.large != 0 && (file == nil || file.size <= largeThreshold) && len(body) > 0 && len(body) <= largeThreshold {
		e.shrink(lease, requestUnits(int64(len(body))), 0)
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "read request body failed")
		return
	}
	if len(body) > maxRequest && file == nil {
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	originalSize := len(body)
	if file != nil {
		originalSize = int(file.size)
		if file.parts != nil {
			r = r.WithContext(context.WithValue(r.Context(), partsKey{}, file.parts))
		} else {
			file.commit()
		}
	} else if originalSize > largeThreshold {
		var parts *largeParts
		body, parts, err = compactRequest(body, r.URL.Path)
		if err != nil {
			captureError(w, err)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), partsKey{}, parts))
	}
	var meta struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
		Effort string `json:"reasoning_effort"`
	}
	if err := json.Unmarshal(body, &meta); err != nil || meta.Model == "" {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	route, ok := e.effortRoute(meta.Model, meta.Effort)
	if !ok {
		writeError(w, http.StatusBadRequest, "reasoning_effort conflicts with model suffix")
		return
	}
	meta.Model = route

	targets := e.cfg.Targets(meta.Model)
	if len(targets) == 0 {
		writeError(w, http.StatusNotFound, "model not configured")
		return
	}
	// key scoping, three layers applied in order:
	//   1. model gate — keys with a models table may only call listed models
	//   2. upstream bindings — global pool carve for this key
	//   3. per-model carve — upstream subset + priority override for exactly
	//      this model, letting one key hold different failover chains per model
	var breakerOff map[string]bool
	groupName := "默认"
	if callerID != "" {
		if k, ok := e.keys.Get(callerID); !ok || k.Disabled {
			writeError(w, http.StatusUnauthorized, "invalid gateway key")
			return
		} else {
			groupName = k.Name
			breakerOff = k.BreakerOff[meta.Model]
			if !k.allowsModel(meta.Model) {
				writeError(w, http.StatusForbidden, "model not available for this key")
				return
			}
			targets = e.withAttached(meta.Model, targets, k.Models[meta.Model])
			if len(k.Bindings) > 0 {
				scoped := targets[:0]
				for _, t := range targets {
					if k.allows(t.Upstream) {
						scoped = append(scoped, t)
					}
				}
				targets = scoped
			}
			if scope, has := k.scopeFor(meta.Model); has {
				if len(scope.Upstreams) > 0 {
					allowed := map[string]bool{}
					for _, u := range scope.Upstreams {
						allowed[u] = true
					}
					scoped := targets[:0]
					for _, t := range targets {
						if allowed[t.Upstream] {
							scoped = append(scoped, t)
						}
					}
					targets = scoped
				}
				if len(scope.PriorityOverride) > 0 {
					overridden := make([]config.Target, 0, len(targets))
					for _, t := range targets {
						if p, ok := scope.PriorityOverride[t.Upstream]; ok {
							t.Priority = p
						}
						overridden = append(overridden, t)
					}
					targets = overridden
				}
			}
			if len(targets) == 0 {
				writeError(w, http.StatusForbidden, "no upstream available for this key on this model")
				return
			}
		}
	}

	parts, _ := r.Context().Value(partsKey{}).(*largeParts)
	opaqueChat := parts != nil && parts.opaque && r.URL.Path == "/v1/chat/completions"
	if opaqueChat || r.URL.Path == "/v1/responses" || r.URL.Path == "/v1/messages" {
		var eligible []config.Target
		for _, t := range targets {
			up, ok := e.cfg.UpstreamByName(t.Upstream)
			if ok && !(parts != nil && parts.opaque && up.ResponsesMode == "messages" && r.URL.Path == "/v1/responses") && supportsPath(up, t.Model, r.URL.Path, opaqueChat) {
				eligible = append(eligible, t)
			}
		}
		if len(eligible) == 0 {
			if opaqueChat {
				writeError(w, 413, "oversized Chat structure requires native Messages for this model")
				return
			}
			writeError(w, 400, "requested protocol unavailable for this model")
			return
		}
		targets = eligible
	}
	orderTimeout, stall := e.cfg.OrderTimeout.D(), e.cfg.StallTimeout.D()
	if policy != nil && policy.Revision > 0 {
		orderTimeout = time.Duration(policy.Policy.Order) * time.Second
		stall = time.Duration(policy.Policy.Stall) * time.Second
	}
	deadline := arrival.Add(orderTimeout)
	var seed uint64
	if e.cfg.StickyTTL.D() > 0 && !e.sticky.control.disabled.Load() && len(targets) > 1 {
		if p, _ := r.Context().Value(partsKey{}).(*largeParts); p != nil {
			seed = p.seed
		} else {
			seed = sessionSeed(body)
		}
		seed = scopedSeed(r, seed, meta.Model, callerID)
	}
	inputTokens := estimateInputTokens(body)
	if originalSize > largeThreshold {
		inputTokens = max(inputTokens, originalSize/4)
	}
	home := e.routingHome(r.Context(), seed)
	order := e.planWithHome(targets, seed, home, time.Now(), breakerOff, callerID, meta.Model)
	if seed != 0 && len(order) > 1 {
		e.sticky.control.eligible.Add(1)
		if home == order[0].up.Name {
			e.sticky.control.hits.Add(1)
		}
	}

	start := time.Now()
	reqID := eventReqID()
	if e.cfg.StatusOrRefusedOnly {
		w.Header().Set("X-Failover-Request-ID", reqID)
	}
	var chain *auditChain
	if e.audit != nil || e.errorDB != nil {
		chain = &auditChain{id: reqID, group: groupName, model: meta.Model}
		r = r.WithContext(context.WithValue(r.Context(), auditKey{}, chain))
		if e.audit != nil {
			defer chain.finish(e.audit)
		}
	}
	var lastErr error
	notifyOff := false
	lastStatus := 0
	attempts := 0
	failedStreams := map[string]bool{}
	for _, cand := range order {
		cand.stall = stall
		if cand.stall <= 0 {
			cand.stall = config.DefaultStallTimeout
		}
		cand.outputStall = time.Duration(e.cfg.OutputStallSeconds) * time.Second
		cand.secondLimit = time.Duration(e.cfg.SecondGapSeconds) * time.Second
		if cand.outputStall <= 0 {
			cand.outputStall = 60 * time.Second
		}
		if cand.secondLimit <= 0 {
			cand.secondLimit = 10 * time.Second
		}
		if policy != nil && policy.Revision > 0 {
			cand.outputStall, cand.secondLimit = policy.outputWindows(cand.up.Name, meta.Model)
		}
		if r.Context().Err() != nil {
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		// Claim only when actually dialing; fallback probes share the same gate.
		breaker := e.breakerKey(cand.target)
		var ticket healthTicket
		if !cand.breakerOff {
			var admitted bool
			ticket, admitted = e.health.begin(cand.healthKey, time.Now(), cand.probe)
			if !admitted {
				continue
			}
			cand.probe = ticket.probe
		}
		var budget time.Duration
		if policy != nil && policy.Revision > 0 {
			budget = policy.budget(cand.up.Name, meta.Model, meta.Stream, inputTokens)
		} else {
			budget = e.windowFor(cand, meta.Stream, inputTokens)
			if len(order) == 1 && !meta.Stream && cand.up.Window == 0 && cand.target.Window == 0 {
				budget = max(budget, e.cfg.SingleNonStreamWindow.D())
			}
		}
		// Never divide a hop by the number of remaining candidates.
		budget = min(remaining, budget)
		if e.cfg.StatusOrRefusedOnly {
			// Sub has one absolute order deadline, including prior rejected hops.
			budget = remaining
		}
		attempts++
		hopStart := time.Now()
		var firstOutput time.Time
		outcome, status, err := e.hop(w, r, cand, meta.Model, meta.Stream, body, budget, &firstOutput)
		if repeatRisk(err) {
			failedStreams[cand.up.Name] = true
		}
		inputFault := err == streamFault("context_limit") || err == streamFault("rate_limit") || err == streamFault("invalid_request")
		if chain != nil {
			var first time.Duration
			if !firstOutput.IsZero() {
				first = firstOutput.Sub(hopStart)
			}
			chain.timing(first, inputTokens, budget, meta.Stream)
		}
		if cand.breakerOff && (status == 0 || status >= 500 || status == 200) {
			notifyOff = true
		}
		if status != 0 {
			lastStatus = status
		}
		elapsed := time.Since(hopStart)
		e.events.add(Event{
			At: time.Now(), Kind: "hop_end", Upstream: cand.up.Name, Model: cand.target.Model,
			Outcome: outcome.String(), Status: status, Elapsed: float64(elapsed.Milliseconds()),
			Req: reqID,
		})
		// measurement-driven ordering evidence: delivered hops count as
		// success with their time-to-first-byte; judged failures count as
		// failure. Inconclusive outcomes (client gone, request faults, 429)
		// teach nothing about the upstream and are excluded.
		switch outcome {
		case outcomeDelivered:
			// Only the winning hop contributes latency. Exclude generation after
			// first effective output and downstream writes from routing scores.
			var ttft float64
			if !firstOutput.IsZero() {
				ttft = firstOutput.Sub(hopStart).Seconds()
			}
			e.stats.Observe(breaker, true, ttft)
			e.stats.Observe(cand.up.Name, true, ttft)
			if callerID != "" {
				e.keyStats.Observe(callerID, cand.up.Name, true, ttft)
				e.routeKeys.Observe(callerID, breaker, true, ttft)
			}
		case outcomeWindow, outcomeEmpty, outcomeError, outcomeInterrupted:
			if !inputFault && !requestFault(status) && status != http.StatusTooManyRequests {
				e.stats.Observe(breaker, false, 0)
				e.stats.Observe(cand.up.Name, false, 0)
				if callerID != "" {
					e.keyStats.Observe(callerID, cand.up.Name, false, 0)
					e.routeKeys.Observe(callerID, breaker, false, 0)
				}
			}
		}
		if e.store != nil {
			if sr, ttft := e.stats.scoreAt(breaker, time.Now()); sr != 1 || ttft != 0 {
				e.store.WriteStats(breaker, sr, ttft, 0, time.Now(), e.statsTTL())
			}
			if sr, ttft := e.stats.scoreAt(cand.up.Name, time.Now()); sr != 1 || ttft != 0 {
				e.store.WriteStats(cand.up.Name, sr, ttft, 0, time.Now(), e.statsTTL())
			}
		}
		// refresh evidence gauges for EVERY upstream on each hop — a suppressed
		// upstream has no hops of its own, and per-hop-only refresh would freeze
		// its decaying score at the last observed value forever
		for _, u := range e.cfg.Upstreams {
			e.metrics.SetGauge("failover_upstream_success_rate", "EWMA delivery success rate per upstream",
				e.stats.SR(u.Name), "upstream", u.Name)
			e.metrics.SetGauge("failover_upstream_composite_score", "Composite measured score per upstream",
				e.stats.CompositeScore(u.Name), "upstream", u.Name)
		}
		e.metrics.SetGauge("failover_upstream_effective_rank", "priority + weight*success-rate used for ordering",
			float64(cand.target.Priority)+e.cfg.PriorityWeight*e.stats.SR(breaker), "upstream", cand.up.Name, "model", meta.Model)
		if outcome == outcomeDelivered {
			_, ttft := e.stats.scoreAt(cand.up.Name, time.Now())
			e.metrics.SetGauge("failover_upstream_ttft_seconds", "EWMA seconds to first effective byte",
				ttft, "upstream", cand.up.Name)
		}
		e.metrics.Inc("failover_hops_total", "Hops by outcome",
			"upstream", cand.up.Name, "outcome", outcome.String())
		e.metrics.Add("failover_hop_duration_seconds_sum", "Sum of hop durations",
			elapsed.Seconds(), "upstream", cand.up.Name)
		e.metrics.Inc("failover_hop_duration_seconds_count", "Hop count",
			"upstream", cand.up.Name)

		// A request fault (bad body, unknown model, too large) rejects this
		// request, not the upstream, and 429 is backpressure: neither may push
		// a provider into cooldown. Credential/quota faults (401/402/403) and
		// 5xx do cool it down. A caller that hung up says nothing either.
		skipCooldown := inputFault || requestFault(status) || status == http.StatusTooManyRequests
		switch {
		case cand.breakerOff:
			// Keep observations above, but do
			// not change shared breaker/probe state owned by multi-route callers.
			if outcome != outcomeDelivered && outcome != outcomeClientGone {
				e.log.Warn("upstream failed, breaker disabled", "upstream", cand.up.Name, "model", cand.target.Model, "outcome", outcome.String(), "status", status)
			}
		default:
			now := time.Now()
			change := e.health.finish(ticket, now, outcome == outcomeDelivered, outcome == outcomeClientGone || skipCooldown)
			if change.recovered {
				if e.store != nil {
					e.store.WriteHealthSuccess(cand.healthKey)
				}
				e.log.Info("breaker recovered", "upstream", cand.up.Name, "model", meta.Model, "group", groupName)
			} else if change.cooldown > 0 {
				e.events.add(Event{At: now, Kind: "cooling", Model: meta.Model, Upstream: cand.up.Name, Detail: change.cooldown.String(), Elapsed: float64(elapsed.Milliseconds()), Req: reqID})
				if e.store != nil {
					e.store.WriteHealthFail(cand.healthKey, change.trips, now.Add(change.cooldown), e.failTTL())
				}
				e.log.Warn("breaker opened", "upstream", cand.up.Name, "model", meta.Model, "group", groupName, "cooldown", change.cooldown, "status", status)
			}
		}

		// betrayal bookkeeping: a hop that failed THIS conversation mid-flight
		// earns a never-return mark for the thread; surviving hops later in the
		// same order prove the migration happened.
		if seed != 0 && outcome != outcomeDelivered && outcome != outcomeClientGone &&
			!skipCooldown {
			now := time.Now()
			e.sticky.betray(seed, cand.up.Name, now)
			if e.store != nil {
				e.store.WriteStickyBetray(seed, cand.up.Name, now.Add(e.cfg.StickyTTL.D()), e.cfg.StickyTTL.D())
			}
		}
		if seed != 0 && outcome == outcomeDelivered {
			e.sticky.forgive(seed, cand.up.Name)
			if e.store != nil {
				e.store.WriteStickyForgive(seed, cand.up.Name, e.cfg.StickyTTL.D())
			}
		}

		switch outcome {
		case outcomeDelivered:
			e.events.add(Event{At: time.Now(), Kind: "delivered", Upstream: cand.up.Name,
				Model: meta.Model, Elapsed: float64(time.Since(start).Milliseconds()), Req: reqID})
			e.ts.observe(time.Now(), cand.up.Name, true, float64(time.Since(start).Milliseconds()), e.statsSnapshotMap())
			if seed != 0 {
				e.rememberHome(seed, cand.up.Name)
				if e.store != nil {
					e.store.WriteStickyHome(seed, cand.up.Name, e.cfg.StickyTTL.D())
				}
			}
			e.metrics.Inc("failover_requests_total", "Requests by result",
				"model", meta.Model, "result", "delivered")
			return
		case outcomeInterrupted:
			// Never replay committed content, but count this hop as a failure.
			e.ts.observe(time.Now(), cand.up.Name, false, float64(time.Since(start).Milliseconds()), e.statsSnapshotMap())
			e.metrics.Inc("failover_requests_total", "Requests by result", "model", meta.Model, "result", "interrupted")
			return
		case outcomeClientGone:
			e.metrics.Inc("failover_requests_total", "Requests by result",
				"model", meta.Model, "result", "client_gone")
			return
		}
		lastErr = err
		if e.cfg.StatusOrRefusedOnly && !canSwitchUpstream(err) {
			// A previous rejected hop must not mask this terminal failure.
			lastStatus = status
			w.Header().Set("X-Failover-Retry", "exhausted")
			break
		}
	}
	e.metrics.Inc("failover_requests_total", "Requests by result",
		"model", meta.Model, "result", "failed")
	e.events.add(Event{At: time.Now(), Kind: "request_failed", Model: meta.Model,
		Status: 502, Detail: "all upstreams exhausted", Req: reqID})
	e.ts.observe(time.Now(), "", false, 0, e.statsSnapshotMap())
	if lastErr != nil {
		e.log.Error("order failed", "model", meta.Model, "elapsed", time.Since(start), "err", lastErr)
	}
	w.Header().Set("X-Failover-Attempts", strconv.Itoa(attempts))
	status := http.StatusBadGateway
	message := "all upstreams failed"
	if requestFault(lastStatus) {
		status = lastStatus
		message = "request rejected by the configured upstreams"
		if errors.Is(lastErr, errUnsupported) {
			message = "unsupported or conflicting request options for this model"
		}
	}
	// This engine reached a configured model chain, including when every
	// eligible probe was busy. Never mark auth, admission or request errors.
	if status == http.StatusBadGateway && len(order) > 0 && r.Context().Err() == nil {
		w.Header().Set("X-Failover-Scope", "model")
	}
	w.Header().Del("X-Failover-Breaker")
	if notifyOff && status == 502 && (lastStatus < 400 || lastStatus >= 500) {
		w.Header().Set("X-Failover-Breaker", "off")
	}
	if status == 502 && meta.Stream && attempts == len(targets) && exhaustedLongPass(r.URL.Path, inputTokens, time.Since(start), len(targets), chain.withSingleSilentWindow(failedStreams, attempts)) {
		w.Header().Set("X-Failover-Retry", "exhausted")
		e.log.Info("long stream chain exhausted", "attempts", attempts)
	}
	writeError(w, status, message)
}

// requestFault reports whether an upstream status rejects this request rather
// than the upstream (bad body, unknown model, too large, unsupported media).
func requestFault(status int) bool {
	switch status {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusConflict,
		http.StatusRequestEntityTooLarge, http.StatusUnsupportedMediaType,
		http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// windowFor resolves the pre-output budget of one hop. The base comes from
// the target binding, then the upstream default, then the global window —
// and the base scales with the request's input size because prefill time is
// linear in prompt length: a 200k-token conversation legitimately needs
// minutes before the first token, while a one-liner should fail over fast.
// Explicit target/upstream overrides replace the base but keep the scaling —
// they calibrate the upstream's speed, not the request's size.
func (e *Engine) windowFor(cand candidate, stream bool, inputTokens int) time.Duration {
	base := e.cfg.Window.D()
	if !stream {
		base = e.cfg.NonStreamWindow.D()
	}
	if cand.up.Window > 0 {
		base = cand.up.Window.D()
	}
	if cand.target.Window > 0 {
		base = cand.target.Window.D()
	}
	if e.cfg.WindowPer1K <= 0 || inputTokens <= 0 {
		return base
	}
	extra := time.Duration(int64(inputTokens) * int64(e.cfg.WindowPer1K.D()) / 1000)
	if maxExtra := e.cfg.WindowMaxExtra.D(); extra > maxExtra {
		extra = maxExtra
	}
	return base + extra
}

// callerKey identifies who is calling: master key yields "" (unscoped, whole
// pool); a user key yields its id; anything else rejects. User keys are looked
// up in constant time — the hot path stays memory-only.
func (e *Engine) callerKey(r *http.Request) (string, bool) {
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if r.URL.Path == "/v1/messages" && got == "" {
		got = r.Header.Get("X-Api-Key")
	}
	if e.cfg.MasterKey != "" && subtle.ConstantTimeCompare([]byte(got), []byte(e.cfg.MasterKey)) == 1 {
		return "", true
	}
	if got == "" {
		return "", e.cfg.MasterKey == ""
	}
	if k, ok := e.keys.Get(KeyHandle(got)); ok && !k.Disabled {
		return k.ID, true
	}
	return "", false
}

func (e *Engine) authorized(r *http.Request) bool {
	_, ok := e.callerKey(r)
	return ok
}

// Keep failures scoped to the physical model, including key-specific attachments.
func (e *Engine) breakerKey(t config.Target) string {
	return strconv.Itoa(len(t.Upstream)) + ":" + t.Upstream + ":" + t.Model
}

// plan orders candidates: healthy first, then (only when every candidate is
// cooling) one fail-open probe per candidate, in the same priority order.
// Inside one priority tier, measured evidence reorders candidates: the
// upstream with the better long-memory success rate — then the faster first
// byte — goes first. Tiers are never crossed: priority is an operator's
// cost/quality decision, measurement only breaks ties within it.
func (e *Engine) plan(targets []config.Target, seed uint64, now time.Time, callerID ...string) []candidate {
	return e.planWithBreakers(targets, seed, now, nil, callerID...)
}

// Keep physical supplier statistics separate from the circuit identity.
// Only a non-secret digest goes to persistence; health summaries omit it.
func (e *Engine) scopedHealth(t config.Target, caller, model string) string {
	return e.breakerKey(config.Target{Upstream: t.Upstream, Model: model}) + "|" + KeyHandle(strconv.Itoa(len(caller))+":"+caller+":"+t.Model)
}
func (e *Engine) planWithBreakers(targets []config.Target, seed uint64, now time.Time, off map[string]bool, callerID ...string) []candidate {
	return e.planWithHome(targets, seed, e.sticky.home(seed, now), now, off, callerID...)
}

func (e *Engine) planWithHome(targets []config.Target, seed uint64, home string, now time.Time, off map[string]bool, callerID ...string) []candidate {
	caller, model := "", ""
	if len(callerID) > 0 {
		caller = callerID[0]
	}
	if len(callerID) > 1 {
		model = callerID[1]
	}
	var healthy, all []candidate
	for _, t := range targets {
		up, ok := e.cfg.UpstreamByName(t.Upstream)
		if !ok {
			continue
		}
		c := candidate{target: t, up: up, breakerOff: off[t.Upstream]}
		c.healthKey = e.breakerKey(t)
		if model != "" {
			c.healthKey = e.scopedHealth(t, caller, model)
		}
		all = append(all, c)
		if c.breakerOff {
			healthy = append(healthy, c)
		} else if ok, _ := e.health.Admit(c.healthKey, now); ok {
			healthy = append(healthy, c)
		}
	}
	order := healthy
	if len(healthy) == 0 {
		for i := range all {
			all[i].probe = true
		}
		order = all
	}
	sort.SliceStable(order, func(i, j int) bool {
		ei := float64(order[i].target.Priority) + e.cfg.PriorityWeight*e.srFor(caller, e.breakerKey(order[i].target))
		ej := float64(order[j].target.Priority) + e.cfg.PriorityWeight*e.srFor(caller, e.breakerKey(order[j].target))
		// deadband: reliability differences below noise keep the static order
		// instead of oscillating on every EWMA update
		if ei > ej+0.02 {
			return true
		}
		if ej > ei+0.02 {
			return false
		}
		return e.stats.betterThan(e.breakerKey(order[i].target), e.breakerKey(order[j].target))
	})
	order = e.filterBetrayed(order, seed, now)
	order = e.applySticky(order, seed, home, now)
	return order
}

// filterBetrayed demotes upstreams that betrayed this conversation, as long
// as at least one innocent candidate remains. When every candidate is
// tainted the thread has nowhere else to go and the marks are ignored —
// a betrayal list must never cause an outage.
func (e *Engine) filterBetrayed(order []candidate, seed uint64, now time.Time) []candidate {
	if seed == 0 || e.cfg.StickyTTL.D() <= 0 || len(order) < 2 {
		return order
	}
	betrayed := e.sticky.betrayedSet(seed, now)
	if len(betrayed) == 0 {
		return order
	}
	out := make([]candidate, 0, len(order))
	for _, c := range order {
		if !betrayed[c.up.Name] {
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		return order // nowhere innocent left: ignore the marks
	}
	for _, c := range order {
		if betrayed[c.up.Name] {
			out = append(out, c)
		}
	}
	return out
}

// srFor resolves the success rate one caller should be routed by: the key's
// own evidence when sufficient, else the global pool evidence — a fresh key
// inherits fleet wisdom instead of starting blind.
func (e *Engine) srFor(caller, upstream string) float64 {
	if caller != "" {
		if sr, ok := e.routeKeys.sr(caller, upstream); ok {
			return sr
		}
	}
	return e.stats.SR(upstream)
}

// callerSeedSalt derives a per-tenant sticky namespace salt.
func callerSeedSalt(callerID string) uint64 {
	h := uint64(1469598103934665603)
	for i := 0; i < len(callerID); i++ {
		h ^= uint64(callerID[i])
		h *= 1099511628211
	}
	return h
}

// applySticky floats the conversation's remembered home upstream to the front
// when it is already a candidate and not measurably much worse than the best
// alternative. The home may lose its seat only to cooling (it then is not in
// the healthy order at all) or to a composite-score deficit beyond the
// configured margin — a cache hit is worth a small reliability difference,
// not a large one.
func (e *Engine) applySticky(order []candidate, seed uint64, home string, now time.Time) []candidate {
	if seed == 0 || e.cfg.StickyTTL.D() <= 0 || len(order) < 2 {
		return order
	}
	if home == "" || e.sticky.isBetrayed(seed, home, now) {
		return order
	}
	homeIdx, homeProbe := -1, false
	for i, c := range order {
		if c.up.Name == home {
			homeIdx, homeProbe = i, c.probe
			break
		}
	}
	if homeIdx <= 0 {
		return order // already first, or absent (cooling / not a candidate)
	}
	if homeProbe {
		return order // fail-open probes stay in configured order
	}
	// stickiness is measured on reliability only: a slower-but-dependable
	// home still beats a fast stranger because the cache hit pays for the
	// speed difference; only a real reliability gap breaks the affinity
	bestSR := e.stats.SR(e.breakerKey(order[0].target))
	homeSR := e.stats.SR(e.breakerKey(order[homeIdx].target))
	if homeSR+e.cfg.StickyMargin < bestSR {
		return order // home degraded beyond what a cache hit is worth
	}
	out := make([]candidate, 0, len(order))
	out = append(out, order[homeIdx])
	out = append(out, order[:homeIdx]...)
	out = append(out, order[homeIdx+1:]...)
	return out
}

func (e *Engine) hop(w http.ResponseWriter, r *http.Request, cand candidate,
	clientModel string, stream bool, body []byte, budget time.Duration, firstOutput *time.Time) (hopOutcome, int, error) {

	stash := &retryAfterStash{}
	fastUsed := 0
	hopStart := time.Now()
	for attempt := 0; attempt < 3; attempt++ {
		left := budget - time.Since(hopStart)
		if left <= 0 {
			return outcomeWindow, 0, ErrWindow
		}
		outcome, status, err := e.attempt(w, r, cand, clientModel, stream, body, left, stash, firstOutput)
		// Probe hops skip every retry flavor: a probe is a disposable
		// fail-open try, and failure already re-cools the upstream.
		if !e.cfg.StatusOrRefusedOnly && !e.cfg.SingleAttempt && !cand.probe && outcome != outcomeInterrupted && outcome != outcomeDelivered && outcome != outcomeClientGone {
			if retriable, delay, fast := e.retryVerdict(status, err, attempt, time.Since(hopStart), stash, fastUsed); retriable {
				if delay >= budget-time.Since(hopStart) {
					return outcome, status, err
				}
				if fast {
					fastUsed++
				}
				e.log.Info("retrying same upstream",
					"upstream", cand.up.Name, "status", status, "delay", delay, "attempt", attempt+1)
				select {
				case <-time.After(delay):
					continue
				case <-r.Context().Done():
					return outcomeClientGone, 0, r.Context().Err()
				}
			}
		}
		return outcome, status, err
	}
	return outcomeError, 0, errors.New("rate limited")
}

// retryVerdict decides whether a failed attempt deserves another shot on the
// SAME upstream, and after what delay. The taxonomy:
//
//   - 429: backpressure, retry with backoff (or the upstream's Retry-After)
//   - pre-header transport errors: half-open connections and blips, retry once
//     immediately — they cost milliseconds and are overwhelmingly transient
//   - fast 502/503/504: overload blips, retry once after a short pause — but
//     only when the failure itself was fast, because doubling a 30s failure
//     is worse than switching providers
//
// Everything else — silence, timeouts, empty deliveries, deterministic 4xx —
// never retries: the cost of a wrong retry is a full window, the benefit of
// diversity is immediate.
func (e *Engine) retryVerdict(status int, err error, attempt int, elapsed time.Duration,
	stash *retryAfterStash, fastUsed int) (retriable bool, delay time.Duration, fast bool) {
	if attempt >= 2 {
		return false, 0, false
	}
	if status == http.StatusTooManyRequests {
		delay := time.Duration(1<<attempt) * 800 * time.Millisecond
		if ra := stash.take(); ra > 0 {
			if ra > 8*time.Second {
				return false, 0, false // waiting longer than switching costs
			}
			delay = ra
		}
		return true, delay, false
	}
	if fastUsed >= e.cfg.FastRetry {
		return false, 0, false
	}
	if errors.Is(err, errPreHeader) {
		return true, 0, true
	}
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		if elapsed <= e.cfg.FastRetryUnder.D() {
			return true, 300 * time.Millisecond, true
		}
	}
	return false, 0, false
}

func (e *Engine) attempt(w http.ResponseWriter, r *http.Request, cand candidate,
	clientModel string, stream bool, body []byte, budget time.Duration, stash *retryAfterStash, firstOutput *time.Time) (result hopOutcome, code int, cause error) {

	hopCtx, cancel := context.WithCancelCause(r.Context())
	timer := time.AfterFunc(budget, func() { cancel(ErrWindow) })
	defer func() {
		timer.Stop()
		cancel(nil)
	}()

	ad, err := adapterFor(cand.up.Kind)
	if path := r.URL.Path; path == "/v1/messages" || path == "/v1/responses" {
		base, _ := splitEffort(clientModel)
		if path == "/v1/responses" && cand.up.ResponsesMode == "messages" {
			ad = newResponsesBridge(base)
		} else {
			ad = &nativeAdapter{route: base, path: strings.TrimPrefix(path, "/v1"), version: r.Header.Get("Anthropic-Version"), beta: strings.Join(r.Header.Values("Anthropic-Beta"), ",")}
		}
	}
	if err != nil {
		return outcomeError, 0, err
	}
	if a, ok := ad.(*anthropicAdapter); ok {
		a.beta = strings.Join(r.Header.Values("Anthropic-Beta"), ",")
		a.version = r.Header.Get("Anthropic-Version")
	}
	req, err := ad.buildRequest(hopCtx, cand.up, cand.target.Model, body)
	if err != nil {
		if errors.Is(err, errUnsupported) {
			return outcomeError, http.StatusBadRequest, err
		}
		return outcomeError, 0, fmt.Errorf("build request: %w", err)
	}
	if parts, ok := r.Context().Value(partsKey{}).(*largeParts); ok {
		if parts.disk != nil {
			copyParts := *parts
			_, level := splitEffort(cand.target.Model)
			copyParts.mappedEffort = level != ""
			parts = &copyParts
		}
		if err := parts.restore(req); err != nil {
			return outcomeError, 400, err
		}
	}
	// Only count actual outbound calls, including retries inside one hop.
	var progress outputProgress
	var observedStatus int
	var transportErr error
	chain, _ := r.Context().Value(auditKey{}).(*auditChain)
	started := time.Now()
	defer func() {
		if chain != nil {
			auditErr := cause
			if transportErr != nil {
				auditErr = transportErr
			}
			chain.add(started, cand, observedStatus, result, auditErr)
			progress.record(&chain.rows[len(chain.rows)-1], result, cand.secondLimit)
			if result == outcomeInterrupted {
				chain.rows[len(chain.rows)-1].Interrupted = true
			}
		}
		if stream && e.cfg.StatusOrRefusedOnly && (result == outcomeInterrupted || result == outcomeClientGone || result == outcomeWindow) {
			e.logStreamFailure(chain, &progress, result, cause, started, *firstOutput, budget, cand.up.Name, clientModel, observedStatus)
		}
	}()
	resp, err := e.client.Do(req)
	transportErr = err
	if err != nil {
		if r.Context().Err() != nil {
			return outcomeClientGone, 0, r.Context().Err()
		}
		if e.cfg.StatusOrRefusedOnly {
			e.archiveFailure(chain, cand, r, nil, err, started, cancel)
		}
		if errors.Is(context.Cause(hopCtx), ErrWindow) {
			return outcomeWindow, 0, ErrWindow
		}
		return outcomeError, 0, fmt.Errorf("%w: %w", errPreHeader, err)
	}
	observedStatus = resp.StatusCode
	defer resp.Body.Close()

	if e.cfg.StatusOrRefusedOnly && resp.StatusCode >= 200 && resp.StatusCode < 300 && sameProtocol(ad) {
		result, code, cause = relaySubResponse(w, resp, hopCtx, r, firstOutput)
		if result == outcomeInterrupted {
			e.archiveFailure(chain, cand, r, resp, cause, started, cancel)
		}
		return result, code, cause
	}
	if resp.StatusCode != http.StatusOK && (!e.cfg.StatusOrRefusedOnly || resp.StatusCode < 200 || resp.StatusCode >= 300) {
		if e.cfg.StatusOrRefusedOnly {
			e.archiveFailure(chain, cand, r, resp, nil, started, cancel)
		}
		if !e.cfg.StatusOrRefusedOnly {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			stash.set(resp.Header.Get("Retry-After"))
		}
		return outcomeError, resp.StatusCode,
			upstreamStatus(resp.StatusCode)
	}

	if !stream {
		return e.nonStreamAttempt(w, cand, ad, clientModel, resp.Body, hopCtx, r, firstOutput)
	}
	return e.streamAttempt(w, cand, ad, clientModel, resp.Body, hopCtx, r, timer, firstOutput, &progress)
}

const maxSSELine = 4 << 20

// readSSELine reads one '\n'-terminated line with a hard size cap. ReadBytes
// would buffer an unbounded single line, letting a broken or hostile upstream
// grow memory without limit; ErrBufferFull overflow is reassembled up to the
// cap and then reported as errLineTooLong.
func readSSELine(br *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		frag, err := br.ReadSlice('\n')
		line = append(line, frag...)
		if err == bufio.ErrBufferFull {
			if len(line) > maxSSELine {
				return line, errLineTooLong
			}
			continue
		}
		return line, err
	}
}

// By default streamAttempt forwards the upstream stream only after the first effective
// frame. Until then every byte stays in a local buffer, so a hop that dies or
// times out is invisible to the client and can be safely replaced.
func (e *Engine) streamAttempt(w http.ResponseWriter, cand candidate, ad adapter, clientModel string, body io.Reader,
	hopCtx context.Context, r *http.Request, timer *time.Timer, firstOutput *time.Time, progress *outputProgress) (hopOutcome, int, error) {

	br := bufio.NewReaderSize(body, 64<<10)
	var pending [][]byte
	immediate := e.cfg.StatusOrRefusedOnly
	committed := immediate
	if immediate {
		// An upstream 200 is final for Sub. Keep protocol conversion and error
		// sanitization, but never stage events or renew the order timer.
		if p, _ := r.Context().Value(partsKey{}).(*largeParts); p != nil && p.file != nil {
			p.file.commit()
		}
		if e.cfg.ExposeUpstream {
			w.Header().Set("X-Failover-Upstream", cand.up.Name)
		}
		w.Header().Set("X-Failover-Retry", "exhausted")
		writeSSEHeaders(w)
		flush(w)
	}
	sawFinish := false
	var pendingBytes int
	var semanticAt time.Time
	eofReason := streamFault("empty_eof")
	interruption := streamErrorFrame(upstreamDiedMessage)
	_, bridge := ad.(*responsesBridge)
	if bridge {
		interruption = nativeError("/responses")
	}
	if n, ok := ad.(*nativeAdapter); ok {
		interruption = nativeError(n.path)
	}

	for {
		line, readErr := readSSELine(br)
		if errors.Is(context.Cause(hopCtx), ErrWindow) {
			line = nil
			readErr = ErrWindow
		}
		if len(line) > 0 {
			if _, native := ad.(*nativeAdapter); !native && !bridge && !sawFinish && hasFinishReason(line) {
				sawFinish = true
			}
			var declared string
			if n, ok := ad.(*nativeAdapter); ok && !committed && n.path == "/responses" && clientModel == "gpt-6.2-sol" {
				declared = n.event
			}
			if immediate {
				switch a := ad.(type) {
				case *nativeAdapter:
					declared = a.event
				case *responsesBridge:
					declared = a.event
				case *anthropicAdapter:
					declared = a.lastEvent
				}
			}
			result, frames := ad.feed(line)
			if immediate {
				if bytes.HasPrefix(bytes.TrimSpace(line), []byte("data:")) {
					progress.diag.lastData = time.Now()
					if n, ok := ad.(*nativeAdapter); ok {
						progress.diag.last = n.lastEvent
					} else if declared != "" {
						progress.diag.last = evidenceTag(declared)
					} else {
						progress.diag.last = "data"
					}
				}
				if result == SniffFailed {
					progress.diag.failed(line, declared)
				}
			}
			if !committed && semanticAt.IsZero() {
				if n, ok := ad.(*nativeAdapter); ok && n.semantic && n.path == "/responses" && r.URL.Path == "/v1/responses" {
					semanticAt = time.Now()
				}
			}
			if !committed && (result == SniffTerminal || result == SniffFailed) && clientModel == "gpt-6.2-sol" && r.URL.Path == "/v1/responses" {
				e.log.Info("responses preoutput evidence", "channel", cand.up.Name, "terminal", result == SniffTerminal, "summary", inspectTerminal(line, declared))
			}
			if !committed && result == SniffActivity && eofReason == "empty_eof" {
				eofReason = "empty_metadata"
			}
			if !committed && result == SniffNothing && len(line) < 65536 && bytes.HasPrefix(bytes.TrimSpace(line), []byte("{")) {
				eofReason = classifyFrame(line, "non_sse_error")
			}
			if result == SniffFailed {
				if !committed {
					return outcomeError, 0, classifyFrame(line, "stream_protocol")
				}
				_, _ = w.Write(interruption)
				flush(w)
				return outcomeInterrupted, 0, errors.New("stream error after commit")
			}
			for i, frame := range frames {
				frames[i] = canonicalResponse(frame, clientModel)
			}
			if immediate {
				// Keep effective output latency distinct from early SSE delivery.
				if result == SniffEffective || result == SniffComplete || result == SniffTerminal {
					now := time.Now()
					if firstOutput.IsZero() {
						*firstOutput = now
					}
					if result != SniffTerminal {
						progress.advance(now)
					}
				}
			} else if committed {
				now := time.Now()
				if !progress.rearm(timer, cand, now, result == SniffEffective) {
					_, _ = w.Write(interruption)
					flush(w)
					return outcomeInterrupted, 0, ErrWindow
				}
				if result != SniffEffective && isHeartbeat(line) {
					progress.heartbeat = max(progress.heartbeat, now.Sub(progress.last))
				}
			}
			if !committed {
				for _, frame := range frames {
					pendingBytes += len(frame)
				}
				if pendingBytes > 16<<20 || len(pending)+len(frames) > 65536 {
					return outcomeError, 0, streamFault("preoutput_limit")
				}
				pending = append(pending, frames...)
				switch result {
				case SniffEffective, SniffComplete:
					now := time.Now()
					if !progress.rearm(timer, cand, now, true) {
						return outcomeWindow, 0, ErrWindow
					}
					*firstOutput = now
					// Only the winning attempt may report a lead. Do not flush
					// speculative frames or change the effective-output timer.
					if !semanticAt.IsZero() {
						w.Header().Set("X-Failover-Semantic-Lead-Ms", strconv.FormatInt(now.Sub(semanticAt).Milliseconds(), 10))
					}
					committed = true
					if p, _ := r.Context().Value(partsKey{}).(*largeParts); p != nil && p.file != nil {
						p.file.commit()
					}
					if n, ok := ad.(*nativeAdapter); ok {
						n.emitted = true
					}
					if e.cfg.ExposeUpstream {
						w.Header().Set("X-Failover-Upstream", cand.up.Name)
					}
					writeSSEHeaders(w)
					for _, frame := range pending {
						if _, err := w.Write(frame); err != nil {
							return outcomeClientGone, 0, err
						}
					}
					pending = nil
					flush(w)
					if result == SniffComplete {
						return outcomeDelivered, 0, nil
					}
				case SniffTerminal:
					return outcomeEmpty, 0, classifyFrame(line, "empty_terminal")
				}
			} else {
				for _, frame := range frames {
					if _, err := w.Write(frame); err != nil {
						return outcomeClientGone, 0, err
					}
				}
				if len(frames) > 0 {
					flush(w)
				}
				if result == SniffTerminal || result == SniffComplete {
					return outcomeDelivered, 0, nil
				}
			}
		}
		if readErr == nil {
			continue
		}
		if readErr == io.EOF {
			break
		}
		if r.Context().Err() != nil {
			return outcomeClientGone, 0, r.Context().Err()
		}
		if committed {
			// The hop already delivered visible bytes and can never be
			// replayed — this includes the post-commit watchdog firing
			// (ErrWindow after commit), so the committed check must come
			// before the window check. The client keeps what it got, plus a
			// unified error frame marking the truncation — a silently
			// truncated stream looks like a finished answer that stopped
			// mid-sentence, which is worse than an explicit interruption.
			if !immediate {
				e.log.Warn("upstream stream broke after delivery", "upstream", cand.up.Name, "err", readErr)
			}
			_, _ = w.Write(interruption)
			flush(w)
			return outcomeInterrupted, 0, readErr
		}
		if errors.Is(context.Cause(hopCtx), ErrWindow) {
			return outcomeWindow, 0, ErrWindow
		}
		return outcomeError, 0, readErr
	}
	if committed {
		if sawFinish {
			if firstOutput.IsZero() {
				*firstOutput = time.Now()
			}
			// content complete, terminator missing: close the stream
			// properly instead of alarming the client — everything the
			// answer needed already arrived.
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
		} else {
			// amputated mid-answer: unified truncation notice — the client
			// must be able to tell "finished" from "interrupted".
			_, _ = w.Write(interruption)
			flush(w)
			if immediate {
				progress.diag.reason = "upstream_early_eof"
			}
			return outcomeInterrupted, 0, io.ErrUnexpectedEOF
		}
		flush(w)
		return outcomeDelivered, 0, nil
	}
	return outcomeEmpty, 0, eofReason
}

// hasFinishReason detects a finish_reason carrying a non-null value in one
// SSE line without fully parsing it — cheap substring logic is enough here
// because both OpenAI chunks and the anthropic converter emit the field in
// exactly these two shapes.
func hasFinishReason(line []byte) bool {
	if !bytes.Contains(line, []byte(`"finish_reason"`)) {
		return false
	}
	return !bytes.Contains(line, []byte(`"finish_reason":null`)) ||
		bytes.Contains(line, []byte(`"finish_reason":"`))
}

func (e *Engine) nonStreamAttempt(w http.ResponseWriter, cand candidate, ad adapter, clientModel string, body io.Reader,
	hopCtx context.Context, r *http.Request, firstOutput *time.Time) (hopOutcome, int, error) {

	respBody, err := io.ReadAll(io.LimitReader(body, maxBody+1))
	if len(respBody) > maxBody {
		return outcomeError, 0, errors.New("oversized supplier response")
	}
	if err != nil {
		if r.Context().Err() != nil {
			return outcomeClientGone, 0, r.Context().Err()
		}
		if errors.Is(context.Cause(hopCtx), ErrWindow) {
			return outcomeWindow, 0, ErrWindow
		}
		return outcomeError, 0, err
	}
	if !ad.effectiveBody(respBody) {
		return outcomeEmpty, 0, errors.New("empty completion body")
	}
	converted, err := ad.convertBody(respBody)
	if err != nil {
		return outcomeError, 0, err
	}
	converted = canonicalResponse(converted, clientModel)
	if e.cfg.ExposeUpstream {
		w.Header().Set("X-Failover-Upstream", cand.up.Name)
	}
	*firstOutput = time.Now()
	writeJSONHeaders(w)
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(converted); err != nil {
		return outcomeClientGone, 0, err
	}
	return outcomeDelivered, 0, nil
}

func writeSSEHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
}

func writeJSONHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
}

func flush(w http.ResponseWriter) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

// writeError emits the gateway's unified terminal error. Error hygiene rules:
// clients must never see upstream internals — no provider names, no upstream
// status text, no quota/credential details — because those leak the operator's
// supplier topology and confuse SDK retry logic. Everything is one consistent
// OpenAI-shaped error; the upstream failure itself is either invisible (the
// failover worked) or flattened into this single shape (the pool is out).
func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(openAIErrorBody(message))
}

func openAIErrorBody(message string) map[string]any {
	return map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    "server_error",
			"code":    "upstream_unavailable",
		},
	}
}

// streamErrorFrame renders the same unified error as an OpenAI SSE data frame,
// for interrupting a stream that already committed content to the client.
func streamErrorFrame(message string) []byte {
	payload, _ := json.Marshal(openAIErrorBody(message))
	return append(append([]byte("data: "), payload...), '\n', '\n')
}

const upstreamDiedMessage = "The upstream connection was interrupted mid-response. The partial output above is incomplete; please retry or continue from it."
