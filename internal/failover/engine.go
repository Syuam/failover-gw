package failover

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/yourorg/failover-gw/internal/config"
	"github.com/yourorg/failover-gw/internal/metrics"
)

const maxBody = 32 << 20

// ErrWindow is the cancel cause of a hop that stayed silent past its
// pre-output window.
var ErrWindow = errors.New("pre-output window expired")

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
	log     *slog.Logger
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
	return &Engine{cfg: cfg, client: client, health: health, metrics: reg, log: log}
}

func (e *Engine) Health() *Health { return e.health }

// ServeHTTP handles POST /v1/chat/completions.
func (e *Engine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !e.authorized(r) {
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

	window := e.cfg.Window.D()
	if !meta.Stream {
		window = e.cfg.NonStreamWindow.D()
	}
	deadline := time.Now().Add(e.cfg.OrderTimeout.D())
	order := e.plan(targets)

	start := time.Now()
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
		budget := min(window, remaining)
		attempts++
		hopStart := time.Now()
		outcome, status, err := e.hop(w, r, cand, meta.Model, meta.Stream, body, budget)
		if status != 0 {
			lastStatus = status
		}
		elapsed := time.Since(hopStart)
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
			if outcome != outcomeDelivered && outcome != outcomeClientGone {
				e.log.Warn("probe hop failed",
					"upstream", cand.up.Name, "outcome", outcome.String(), "err", err)
			}
		case outcome == outcomeDelivered:
			e.health.Success(cand.up.Name)
		case outcome == outcomeClientGone || skipCooldown:
			e.log.Info("hop not counted against upstream",
				"upstream", cand.up.Name, "outcome", outcome.String(), "status", status)
		default:
			cooldown := e.health.Fail(cand.up.Name, time.Now())
			e.log.Warn("hop failed",
				"upstream", cand.up.Name, "model", cand.target.Model,
				"outcome", outcome.String(), "status", status,
				"elapsed", elapsed.Round(time.Millisecond),
				"cooldown", cooldown, "err", err)
		}

		switch outcome {
		case outcomeDelivered:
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

func (e *Engine) authorized(r *http.Request) bool {
	if e.cfg.MasterKey == "" {
		return true
	}
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	return subtle.ConstantTimeCompare([]byte(got), []byte(e.cfg.MasterKey)) == 1
}

// plan orders candidates: healthy first, then (only when every candidate is
// cooling) one fail-open probe per candidate, in the same priority order.
func (e *Engine) plan(targets []config.Target) []candidate {
	now := time.Now()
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
	if len(healthy) > 0 {
		return healthy
	}
	for i := range all {
		all[i].probe = true
	}
	return all
}

func (e *Engine) hop(w http.ResponseWriter, r *http.Request, cand candidate,
	clientModel string, stream bool, body []byte, budget time.Duration) (hopOutcome, int, error) {

	for attempt := 0; attempt < 3; attempt++ {
		outcome, status, err := e.attempt(w, r, cand, clientModel, stream, body, budget)
		if status == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Duration(1<<attempt) * 800 * time.Millisecond
			e.log.Info("upstream rate limited, backing off",
				"upstream", cand.up.Name, "delay", delay)
			select {
			case <-time.After(delay):
				continue
			case <-r.Context().Done():
				return outcomeClientGone, 0, r.Context().Err()
			}
		}
		return outcome, status, err
	}
	return outcomeError, 0, errors.New("rate limited")
}

func (e *Engine) attempt(w http.ResponseWriter, r *http.Request, cand candidate,
	clientModel string, stream bool, body []byte, budget time.Duration) (hopOutcome, int, error) {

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
		return outcomeError, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return outcomeError, resp.StatusCode,
			fmt.Errorf("upstream status %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}

	if !stream {
		return e.nonStreamAttempt(w, cand, ad, resp.Body, hopCtx, r)
	}
	return e.streamAttempt(w, cand, ad, resp.Body, hopCtx, r, timer)
}

// streamAttempt forwards the upstream stream only after the first effective
// frame. Until then every byte stays in a local buffer, so a hop that dies or
// times out is invisible to the client and can be safely replaced.
func (e *Engine) streamAttempt(w http.ResponseWriter, cand candidate, ad adapter, body io.Reader,
	hopCtx context.Context, r *http.Request, timer *time.Timer) (hopOutcome, int, error) {

	br := bufio.NewReaderSize(body, 64<<10)
	var pending [][]byte
	committed := false

	for {
		line, readErr := br.ReadBytes('\n')
		if len(line) > 0 {
			result, frames := ad.feed(line)
			if !committed {
				pending = append(pending, frames...)
				switch result {
				case SniffEffective:
					committed = true
					timer.Stop()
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
		if errors.Is(context.Cause(hopCtx), ErrWindow) {
			return outcomeWindow, 0, ErrWindow
		}
		if committed {
			e.log.Warn("upstream stream broke after delivery",
				"upstream", cand.up.Name, "err", readErr)
			return outcomeDelivered, 0, nil
		}
		return outcomeError, 0, readErr
	}
	if committed {
		return outcomeDelivered, 0, nil
	}
	return outcomeEmpty, 0, errors.New("stream ended before any content")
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

func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": message, "type": "failover_error"},
	})
}
