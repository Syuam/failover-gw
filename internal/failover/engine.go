package failover

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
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
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/metrics"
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
	outcomeClientGone
)

func (o hopOutcome) String() string {
	switch o {
	case outcomeWindow:
		return "window"
	case outcomeEmpty:
		return "empty"
	case outcomeDelivered:
		return "delivered"
	case outcomeClientGone:
		return "client_gone"
	default:
		return "error"
	}
}

type candidate struct {
	target config.Target
	up     config.Upstream
	probe  bool // fail-open probe when every candidate is cooling
}

type Engine struct {
	cfg     *config.Config
	client  *http.Client
	health  *Health
	metrics *metrics.Registry
	stats   *upstreamStats
	sticky  *stickyMap
	log     *slog.Logger
	events  *eventLog
	// store, when non-nil, receives every state mutation write-through so
	// Redis mirrors memory in real time — restarts hydrate exact evidence
	// instead of a seconds-stale snapshot. Writes are fire-and-logged:
	// memory stays authoritative, a dead Redis never blocks traffic.
	store StateWriter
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
	WriteKey(k KeyExport)
	DeleteKey(id string)
}

func NewEngine(cfg *config.Config, client *http.Client, health *Health, reg *metrics.Registry, log *slog.Logger) *Engine {
	if client == nil {
		client = &http.Client{
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
				ForceAttemptHTTP2:   true,
				MaxIdleConns:        200,
				MaxIdleConnsPerHost: 32,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}
	if log == nil {
		log = slog.Default()
	}
	eng := &Engine{cfg: cfg, client: client, health: health, metrics: reg, stats: newUpstreamStats(cfg.EvidenceHalfLife.D()), sticky: newStickyMap(cfg.StickyTTL.D()), log: log, events: newEventLog(512),
		keys: newKeyStore(), keyStats: newKeyStats(cfg.EvidenceHalfLife.D()),
		ts: newTsSampler(10*time.Second, 360)}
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
	Name           string  `json:"name"`
	Kind           string  `json:"kind"`
	BaseURL        string  `json:"base_url"`
	Health         string  `json:"health"`
	SuccessRate    float64 `json:"success_rate"`
	TTFT           float64 `json:"ttft_seconds"`
	Composite      float64 `json:"composite_score"`
	HasEvidence    bool    `json:"has_evidence"`
}

// AdminUpstreams projects every configured upstream with health + evidence.
func (e *Engine) AdminUpstreams() []UpstreamView {
	out := make([]UpstreamView, 0, len(e.cfg.Upstreams))
	snap := e.health.Snapshot(time.Now())
	statsSnap := e.stats.Snapshot()
	for _, u := range e.cfg.Upstreams {
		health := "ok"
		if s, known := snap[u.Name]; known {
			health = s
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
	Model   string            `json:"model"`
	Targets []TargetView      `json:"targets"`
}

type TargetView struct {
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
		mv := ModelView{Model: name}
		for _, t := range e.cfg.Targets(name) {
			mv.Targets = append(mv.Targets, TargetView{
				Upstream: t.Upstream, Model: t.Model, Priority: t.Priority,
				EffRank:     float64(t.Priority) + e.cfg.PriorityWeight*e.stats.SR(t.Upstream),
				SuccessRate: e.stats.SR(t.Upstream),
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

// eventReqID derives a short correlation id for one request's event chain.
func eventReqID(seed uint64, at time.Time) string {
	h := seed ^ uint64(at.UnixNano())
	const alpha = "0123456789abcdef"
	var buf [8]byte
	for i := 7; i >= 0; i-- {
		buf[i] = alpha[h&0xf]
		h >>= 4
	}
	return string(buf[:])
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

// PersistKey write-throughs one key mutation.
func (e *Engine) PersistKey(k *APIKey) {
	if e.store == nil {
		return
	}
	e.store.WriteKey(KeyExport{
		ID: k.ID, Name: k.Name, Disabled: k.Disabled,
		Bindings: append([]string(nil), k.Bindings...), CreatedAt: k.CreatedAt.Unix(),
	})
}

// PersistKeyDelete write-throughs a key deletion.
func (e *Engine) PersistKeyDelete(id string) {
	if e.store != nil {
		e.store.DeleteKey(id)
	}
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
	KeysScan() ([]KeyExport, error)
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
	if items, err := r.KeysScan(); err == nil && len(items) > 0 {
		e.keys.Import(items)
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
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "read request body failed")
		return
	}
	if len(body) > maxBody {
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	var meta struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(body, &meta); err != nil || meta.Model == "" {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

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
	if callerID != "" {
		if k, ok := e.keys.Get(callerID); ok {
			if !k.allowsModel(meta.Model) {
				writeError(w, http.StatusForbidden, "model not available for this key")
				return
			}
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

	deadline := time.Now().Add(e.cfg.OrderTimeout.D())
	seed := sessionSeed(body)
	if callerID != "" {
		// sticky namespaces per tenant so one user's thread never collides
		// with another's identical opening
		seed ^= callerSeedSalt(callerID)
	}
	inputTokens := estimateInputTokens(body)
	order := e.plan(targets, seed, time.Now(), callerID)

	start := time.Now()
	reqID := eventReqID(seed, start)
	var lastErr error
	lastStatus := 0
	attempts := 0
	for _, cand := range order {
		if r.Context().Err() != nil {
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		// lazy singleflight arbitration at hop time: at most one in-flight
		// hop may revalidate a failure-tainted upstream. Losing the race means
		// another request is already paying the validation cost — move on and
		// let the slot holder deliver the verdict. Clean upstreams pass
		// through without any acquisition, so ordinary traffic never
		// serializes. Fail-open probes skip arbitration by design.
		if !cand.probe && !e.health.TryProbe(cand.up.Name, time.Now()) {
			e.log.Info("revalidation slot held by another request, skipping",
				"upstream", cand.up.Name)
			continue
		}
		budget := min(e.windowFor(cand, meta.Stream, inputTokens), remaining)
		attempts++
		hopStart := time.Now()
		outcome, status, err := e.hop(w, r, cand, meta.Model, meta.Stream, body, budget)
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
			e.stats.Observe(cand.up.Name, true, elapsed.Seconds())
			if callerID != "" {
				e.keyStats.Observe(callerID, cand.up.Name, true, elapsed.Seconds())
			}
		case outcomeWindow, outcomeEmpty, outcomeError:
			if !requestFault(status) && status != http.StatusTooManyRequests {
				e.stats.Observe(cand.up.Name, false, 0)
				if callerID != "" {
					e.keyStats.Observe(callerID, cand.up.Name, false, 0)
				}
			}
		}
		if e.store != nil {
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
			float64(cand.target.Priority)+e.cfg.PriorityWeight*e.stats.SR(cand.up.Name), "upstream", cand.up.Name)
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
		skipCooldown := requestFault(status) || status == http.StatusTooManyRequests
		switch {
		case cand.probe:
			switch {
			case outcome == outcomeDelivered:
				e.health.Success(cand.up.Name)
			case outcome == outcomeClientGone || skipCooldown:
				// a probe says nothing about the upstream when the caller
				// hung up or the request itself was rejected
			default:
				// Half-open breaker semantics: a failed probe re-cools the
				// upstream with escalating backoff. Without this, an upstream
				// whose cooldown merely expires would be treated as healthy by
				// the next plan, and every single user request would pay the
				// full pre-output window discovering it is still dead.
				cooldown := e.health.Fail(cand.up.Name, time.Now())
				if e.store != nil {
					e.store.WriteHealthFail(cand.up.Name, 0, time.Now().Add(cooldown), e.failTTL())
				}
				e.log.Warn("probe hop failed, re-cooling",
					"upstream", cand.up.Name, "outcome", outcome.String(),
					"status", status, "cooldown", cooldown, "err", err)
			}
		case outcome == outcomeDelivered:
			e.health.Success(cand.up.Name)
			if e.store != nil {
				e.store.WriteHealthSuccess(cand.up.Name)
			}
		case outcome == outcomeClientGone || skipCooldown:
			// inconclusive for health purposes — but if this hop was the
			// singleflight revalidation probe, release the probe slot so the
			// next request may try again instead of waiting out the TTL
			e.health.EndProbe(cand.up.Name)
			e.log.Info("hop not counted against upstream",
				"upstream", cand.up.Name, "outcome", outcome.String(), "status", status)
		default:
			now := time.Now()
			cooldown := e.health.Fail(cand.up.Name, now)
			e.events.add(Event{At: now, Kind: "cooling", Upstream: cand.up.Name,
				Detail: cooldown.String(), Elapsed: float64(elapsed.Milliseconds()), Req: reqID})
			if e.store != nil {
				e.store.WriteHealthFail(cand.up.Name, 0, now.Add(cooldown), e.failTTL())
			}
			e.log.Warn("hop failed",
				"upstream", cand.up.Name, "model", cand.target.Model,
				"outcome", outcome.String(), "status", status,
				"elapsed", elapsed.Round(time.Millisecond),
				"cooldown", cooldown, "err", err)
		}

		// betrayal bookkeeping: a hop that failed THIS conversation mid-flight
		// earns a never-return mark for the thread; surviving hops later in the
		// same order prove the migration happened.
		if seed != 0 && outcome != outcomeDelivered && outcome != outcomeClientGone &&
			!requestFault(status) && status != http.StatusTooManyRequests {
			now := time.Now()
			e.sticky.betray(seed, cand.up.Name, now)
			if e.store != nil {
				e.store.WriteStickyBetray(seed, cand.up.Name, now.Add(e.cfg.StickyTTL.D()), e.cfg.StickyTTL.D())
			}
		}
		if outcome == outcomeDelivered {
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
			if e.cfg.StickyTTL.D() > 0 {
				e.sticky.record(seed, cand.up.Name, time.Now())
				if e.store != nil {
					e.store.WriteStickyHome(seed, cand.up.Name, e.cfg.StickyTTL.D())
				}
			}
			e.metrics.Inc("failover_requests_total", "Requests by result",
				"model", meta.Model, "result", "delivered")
			return
		case outcomeClientGone:
			e.metrics.Inc("failover_requests_total", "Requests by result",
				"model", meta.Model, "result", "client_gone")
			return
		}
		lastErr = err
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
	if e.cfg.MasterKey != "" && subtle.ConstantTimeCompare([]byte(got), []byte(e.cfg.MasterKey)) == 1 {
		return "", true
	}
	if got == "" {
		return "", e.cfg.MasterKey == ""
	}
	if k, ok := e.keys.Get(got); ok && !k.Disabled {
		return got, true
	}
	return "", false
}

func (e *Engine) authorized(r *http.Request) bool {
	_, ok := e.callerKey(r)
	return ok
}

// plan orders candidates: healthy first, then (only when every candidate is
// cooling) one fail-open probe per candidate, in the same priority order.
// Inside one priority tier, measured evidence reorders candidates: the
// upstream with the better long-memory success rate — then the faster first
// byte — goes first. Tiers are never crossed: priority is an operator's
// cost/quality decision, measurement only breaks ties within it.
func (e *Engine) plan(targets []config.Target, seed uint64, now time.Time, callerID ...string) []candidate {
	var healthy, all []candidate
	for _, t := range targets {
		up, ok := e.cfg.UpstreamByName(t.Upstream)
		if !ok {
			continue
		}
		c := candidate{target: t, up: up}
		all = append(all, c)
		if ok, _ := e.health.Admit(t.Upstream, now); ok {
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
	caller := ""
	if len(callerID) > 0 {
		caller = callerID[0]
	}
	sort.SliceStable(order, func(i, j int) bool {
		ei := float64(order[i].target.Priority) + e.cfg.PriorityWeight*e.srFor(caller, order[i].up.Name)
		ej := float64(order[j].target.Priority) + e.cfg.PriorityWeight*e.srFor(caller, order[j].up.Name)
		// deadband: reliability differences below noise keep the static order
		// instead of oscillating on every EWMA update
		if ei > ej+0.02 {
			return true
		}
		if ej > ei+0.02 {
			return false
		}
		return e.stats.betterThan(order[i].up.Name, order[j].up.Name)
	})
	order = e.filterBetrayed(order, seed, now)
	order = e.applySticky(order, seed, now)
	return order
}

// filterBetrayed removes upstreams that betrayed this conversation, as long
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
	return out
}

// srFor resolves the success rate one caller should be routed by: the key's
// own evidence when sufficient, else the global pool evidence — a fresh key
// inherits fleet wisdom instead of starting blind.
func (e *Engine) srFor(caller, upstream string) float64 {
	if caller != "" {
		if sr, ok := e.keyStats.sr(caller, upstream); ok {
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
func (e *Engine) applySticky(order []candidate, seed uint64, now time.Time) []candidate {
	if seed == 0 || e.cfg.StickyTTL.D() <= 0 || len(order) < 2 {
		return order
	}
	home := e.sticky.home(seed, now)
	if home == "" {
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
	bestSR := e.stats.SR(order[0].up.Name)
	homeSR := e.stats.SR(home)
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
	clientModel string, stream bool, body []byte, budget time.Duration) (hopOutcome, int, error) {

	stash := &retryAfterStash{}
	fastUsed := 0
	hopStart := time.Now()
	for attempt := 0; attempt < 3; attempt++ {
		outcome, status, err := e.attempt(w, r, cand, clientModel, stream, body, budget, stash)
		// Probe hops skip every retry flavor: a probe is a disposable
		// fail-open try, and failure already re-cools the upstream.
		if !cand.probe && outcome != outcomeDelivered && outcome != outcomeClientGone {
			if retriable, delay, fast := e.retryVerdict(status, err, attempt, time.Since(hopStart), stash, fastUsed); retriable {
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
	clientModel string, stream bool, body []byte, budget time.Duration, stash *retryAfterStash) (hopOutcome, int, error) {

	hopCtx, cancel := context.WithCancelCause(r.Context())
	timer := time.AfterFunc(budget, func() { cancel(ErrWindow) })
	defer func() {
		timer.Stop()
		cancel(nil)
	}()

	ad, err := adapterFor(cand.up.Kind)
	if err != nil {
		return outcomeError, 0, err
	}
	req, err := ad.buildRequest(hopCtx, cand.up, cand.target.Model, body)
	if err != nil {
		if errors.Is(err, errUnsupported) {
			return outcomeError, http.StatusBadRequest, err
		}
		return outcomeError, 0, fmt.Errorf("build request: %w", err)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		if r.Context().Err() != nil {
			return outcomeClientGone, 0, r.Context().Err()
		}
		if errors.Is(context.Cause(hopCtx), ErrWindow) {
			return outcomeWindow, 0, ErrWindow
		}
		return outcomeError, 0, fmt.Errorf("%w: %v", errPreHeader, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusTooManyRequests {
			stash.set(resp.Header.Get("Retry-After"))
		}
		return outcomeError, resp.StatusCode,
			fmt.Errorf("upstream status %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}

	if !stream {
		return e.nonStreamAttempt(w, cand, ad, resp.Body, hopCtx, r)
	}
	return e.streamAttempt(w, cand, ad, resp.Body, hopCtx, r, timer)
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

// streamAttempt forwards the upstream stream only after the first effective
// frame. Until then every byte stays in a local buffer, so a hop that dies or
// times out is invisible to the client and can be safely replaced.
func (e *Engine) streamAttempt(w http.ResponseWriter, cand candidate, ad adapter, body io.Reader,
	hopCtx context.Context, r *http.Request, timer *time.Timer) (hopOutcome, int, error) {

	br := bufio.NewReaderSize(body, 64<<10)
	var pending [][]byte
	committed := false
	sawFinish := false

	for {
		line, readErr := readSSELine(br)
		if len(line) > 0 {
			if !sawFinish && hasFinishReason(line) {
				sawFinish = true
			}
			result, frames := ad.feed(line)
			if committed {
				// Any upstream byte — even a blank keepalive — proves life.
				timer.Reset(e.cfg.StallTimeout.D())
			}
			if !committed {
				pending = append(pending, frames...)
				switch result {
				case SniffEffective:
					committed = true
					// Re-arm the hop timer as a post-commit inactivity
					// watchdog: once content reached the client the hop can
					// no longer be replayed, but a silent mid-stream upstream
					// must not hang the client forever.
					timer.Reset(e.cfg.StallTimeout.D())
					w.Header().Set("X-Failover-Upstream", cand.up.Name)
					writeSSEHeaders(w)
					for _, frame := range pending {
						if _, err := w.Write(frame); err != nil {
							return outcomeClientGone, 0, err
						}
					}
					pending = nil
					flush(w)
				case SniffTerminal:
					return outcomeEmpty, 0, errors.New("stream ended before any content")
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
				if result == SniffTerminal {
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
			e.log.Warn("upstream stream broke after delivery",
				"upstream", cand.up.Name, "err", readErr)
			_, _ = w.Write(streamErrorFrame(upstreamDiedMessage))
			flush(w)
			return outcomeDelivered, 0, nil
		}
		if errors.Is(context.Cause(hopCtx), ErrWindow) {
			return outcomeWindow, 0, ErrWindow
		}
		return outcomeError, 0, readErr
	}
	if committed {
		if sawFinish {
			// content complete, terminator missing: close the stream
			// properly instead of alarming the client — everything the
			// answer needed already arrived.
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
		} else {
			// amputated mid-answer: unified truncation notice — the client
			// must be able to tell "finished" from "interrupted".
			_, _ = w.Write(streamErrorFrame(upstreamDiedMessage))
		}
		flush(w)
		return outcomeDelivered, 0, nil
	}
	return outcomeEmpty, 0, errors.New("stream ended before any content")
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

func (e *Engine) nonStreamAttempt(w http.ResponseWriter, cand candidate, ad adapter, body io.Reader,
	hopCtx context.Context, r *http.Request) (hopOutcome, int, error) {

	respBody, err := io.ReadAll(io.LimitReader(body, maxBody))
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
	w.Header().Set("X-Failover-Upstream", cand.up.Name)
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
