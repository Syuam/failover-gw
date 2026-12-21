package failover

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
)

// A unit represents one small in-flight exchange. Reserve extra room for
// envelope rewrites and chunked uploads, and never queue unbounded bodies.
func requestUnits(n int64) int64 {
	if n <= 0 || n > largeThreshold {
		return 24
	}
	return 1 + (n-1)/(256<<10)
}

// Reserve both budgets together, before reading any body. A blocked large
// upload must not consume units needed by ordinary traffic.
type admissionGate struct {
	mu     sync.Mutex
	units  int64
	active int
	large  int
	queue  []*reservation
	limits *config.Config
}

type reservation struct {
	units int64
	large int
	ready chan struct{}
}

func (e *Engine) grantLocked(r *reservation) bool {
	g := e.gateState()
	cfg := g.limits
	if cfg == nil {
		cfg = e.cfg
	}
	if limit := cfg.AdmissionUnits; limit > 0 && r.units > limit-g.units {
		return false
	}
	if g.large+r.large > max(1, cfg.LargeConcurrency) {
		return false
	}
	if limit := cfg.MaxInflight; limit > 0 && g.active >= limit {
		return false
	}
	g.active++
	g.units += r.units
	g.large += r.large
	return true
}

func (e *Engine) acquire(ctx context.Context, size int64) *reservation {
	if ctx.Err() != nil {
		return nil
	}
	r := &reservation{units: requestUnits(size)}
	if size <= 0 || size > largeThreshold {
		r.large = 1
	}
	g := e.gateState()
	g.mu.Lock()
	if e.grantLocked(r) {
		g.mu.Unlock()
		return r
	}
	if len(g.queue) >= e.cfg.AdmissionQueue {
		g.mu.Unlock()
		return nil
	}
	r.ready = make(chan struct{})
	g.queue = append(g.queue, r)
	g.mu.Unlock()
	timer := time.NewTimer(e.cfg.AdmissionWait.D())
	defer timer.Stop()
	select {
	case <-r.ready:
		if ctx.Err() == nil {
			return r
		}
	case <-ctx.Done():
	case <-timer.C:
	}
	g.mu.Lock()
	i := slices.Index(g.queue, r)
	if i >= 0 {
		g.queue = slices.Delete(g.queue, i, i+1)
	}
	g.mu.Unlock()
	// Grant may have raced cancellation/timeout. Return both credits.
	if i < 0 {
		e.release(r)
	}
	return nil
}

func (e *Engine) release(r *reservation) { e.shrink(r, 0, 0) }

func (e *Engine) shrink(r *reservation, units int64, large int) {
	g := e.gateState()
	g.mu.Lock()
	defer g.mu.Unlock()
	if units == 0 && r.units != 0 {
		g.active--
	}
	g.units -= r.units - units
	g.large -= r.large - large
	r.units, r.large = units, large
	e.wakeLocked(g)
}
func (e *Engine) wakeLocked(g *admissionGate) {
	// Oldest eligible waiter first; avoid head-of-line blocking across sizes.
	for i := 0; i < len(g.queue); {
		next := g.queue[i]
		if !e.grantLocked(next) {
			i++
			continue
		}
		g.queue = slices.Delete(g.queue, i, i+1)
		close(next.ready)
	}
}

func capacityError(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "2")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": "gateway_capacity_exceeded", "message": "request capacity reached", "type": "server_error"}})
}
func supportsPath(u config.Upstream, model, path string, opaque bool) bool {
	switch path {
	case "/v1/messages":
		return u.MessageModels == nil || slices.Contains(u.MessageModels, model)
	case "/v1/responses":
		switch strings.TrimSpace(u.ResponsesMode) {
		case "messages":
			return u.MessageModels == nil || slices.Contains(u.MessageModels, model)
		case "native":
			return true
		case "":
			return u.Kind != "anthropic"
		default:
			return false
		}
	}
	return !opaque || u.Kind != "anthropic"
}
