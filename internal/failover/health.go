package failover

import (
	"sync"
	"time"
)

// Health remembers which upstreams recently failed before producing output.
// A failed hop cools down with exponential backoff; a delivered hop clears it.
type Health struct {
	mu       sync.Mutex
	base     time.Duration
	max      time.Duration
	probeTTL time.Duration
	m        map[string]*healthState
}

type healthState struct {
	fails int
	until time.Time
	// probing marks that exactly one request is re-validating this upstream
	// after its cooldown expired. Further requests treat it as still cooling
	// so a dead upstream never gets a thundering herd of full-window probes.
	probing    bool
	probeSince time.Time
}

func NewHealth(base, max, probeTTL time.Duration) *Health {
	if base <= 0 {
		base = 30 * time.Second
	}
	if max < base {
		max = 2 * time.Minute
	}
	if probeTTL <= 0 {
		probeTTL = 6 * time.Minute
	}
	return &Health{base: base, max: max, probeTTL: probeTTL, m: map[string]*healthState{}}
}

// Admit reports whether the upstream may be tried now. cooling is true when
// the upstream is inside its cooldown window; the caller may still probe it
// once when every candidate is cooling.
//
// When a cooldown has just expired, only the first caller is admitted — it
// becomes the single revalidation probe and the state is marked probing.
// Concurrent callers see the upstream as still cooling until the probe
// outcome lands (Success, Fail or EndProbe), so a still-dead upstream costs
// one probe instead of one full-window stall per concurrent request. A probe
// whose outcome never arrives (e.g. panics) is forgotten after probeTTL.
func (h *Health) Admit(name string, now time.Time) (ok, cooling bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.m[name]
	if st == nil {
		return true, false
	}
	if now.Before(st.until) {
		return false, true
	}
	// cooldown expired: singleflight revalidation
	if st.probing && now.Before(st.probeSince.Add(h.probeTTL)) {
		return false, true
	}
	st.probing = true
	st.probeSince = now
	return true, false
}

// EndProbe clears the singleflight probe mark without judging the upstream,
// for inconclusive outcomes (the caller hung up, or the upstream answered
// with a request fault / 429 that neither proves health nor justifies cooling).
func (h *Health) EndProbe(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if st := h.m[name]; st != nil {
		st.probing = false
	}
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
	st.probing = false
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
