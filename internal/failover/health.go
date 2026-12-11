package failover

import (
	"sync"
	"time"
)

// Health remembers which upstreams recently failed before producing output.
// A failed hop cools down with exponential backoff; a delivered hop clears it.
type Health struct {
	mu   sync.Mutex
	base time.Duration
	max  time.Duration
	m    map[string]*healthState
}

type healthState struct {
	fails int
	until time.Time
}

func NewHealth(base, max time.Duration) *Health {
	if base <= 0 {
		base = 30 * time.Second
	}
	if max < base {
		max = 2 * time.Minute
	}
	return &Health{base: base, max: max, m: map[string]*healthState{}}
}

// Admit reports whether the upstream may be tried now. cooling is true when
// the upstream is inside its cooldown window; the caller may still probe it
// once when every candidate is cooling.
func (h *Health) Admit(name string, now time.Time) (ok, cooling bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.m[name]
	if st == nil || !now.Before(st.until) {
		return true, false
	}
	return false, true
}

// Success clears the upstream's cooldown history.
func (h *Health) Success(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.m, name)
}

// Fail records a hop failure and returns the cooldown applied.
func (h *Health) Fail(name string, now time.Time) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.m[name]
	if st == nil {
		st = &healthState{}
		h.m[name] = st
	}
	st.fails++
	cooldown := h.base
	for i := 1; i < st.fails && cooldown < h.max; i++ {
		cooldown *= 2
	}
	if cooldown > h.max {
		cooldown = h.max
	}
	st.until = now.Add(cooldown)
	return cooldown
}

// Snapshot returns "upstream -> state" for /healthz style reporting.
func (h *Health) Snapshot(now time.Time) map[string]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]string, len(h.m))
	for name, st := range h.m {
		if now.Before(st.until) {
			out[name] = "cooling until " + st.until.UTC().Format(time.RFC3339)
		} else {
			out[name] = "ok"
		}
	}
	return out
}
