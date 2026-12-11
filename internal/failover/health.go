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

// Admit reports — WITHOUT acquiring anything — whether the upstream may be
// tried now. cooling is true when the upstream is inside its cooldown window
// or when its revalidation slot is already taken; in both cases the caller
// may still probe it once when every candidate is cooling.
//
// The singleflight slot itself is acquired lazily with TryProbe at the moment
// the hop actually runs. Splitting consultation from acquisition matters
// because plan-time filtering (sticky betrayal lists) can drop a candidate
// after consultation: a slot acquired-but-never-run would leak and pin the
// upstream in permanent revalidation.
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
	// cooldown expired: admissible, but only one concurrent revalidation
	if st.probing && now.Before(st.probeSince.Add(h.probeTTL)) {
		return true, true
	}
	return true, false
}

// TryProbe arbitrates the singleflight revalidation slot at hop time.
//
// It only gates upstreams that have a failure record — for those, at most one
// in-flight hop may revalidate at a time. Upstreams with a clean record (nil
// state, the common case) always pass without acquisition: the slot exists to
// protect recovering upstreams from thundering herds, never to serialize
// ordinary healthy traffic.
func (h *Health) TryProbe(name string, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	st := h.m[name]
	if st == nil {
		return true // no failure history: unrestricted
	}
	if now.Before(st.until) {
		return true // still cooling: no slot semantics, the plan skips it anyway
	}
	if st.probing && now.Before(st.probeSince.Add(h.probeTTL)) {
		return false
	}
	st.probing = true
	st.probeSince = now
	return true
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

// ExportHealth captures the failure states for persistence: name, fail count
// and the remaining cooldown in milliseconds (0 = cooling expired, only the
// escalating count survives).
type HealthExport struct {
	Name      string `json:"name"`
	Fails     int    `json:"fails"`
	CoolingMs int64  `json:"cooling_ms"`
}

// Export returns the current failure states for persistence.
func (h *Health) Export(now time.Time) []HealthExport {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]HealthExport, 0, len(h.m))
	for name, st := range h.m {
		var ms int64
		if now.Before(st.until) {
			ms = st.until.Sub(now).Milliseconds()
		}
		out = append(out, HealthExport{Name: name, Fails: st.fails, CoolingMs: ms})
	}
	return out
}

// Import restores failure states. Stale cooldowns that already expired while
// the gateway was down collapse to zero — the escalating fail count is the
// durable part, since a recovered-after-restart upstream will be revalidated
// by traffic anyway.
func (h *Health) Import(items []HealthExport, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, it := range items {
		if it.Name == "" || it.Fails <= 0 {
			continue
		}
		h.m[it.Name] = &healthState{
			fails: it.Fails,
			until: now.Add(time.Duration(it.CoolingMs) * time.Millisecond),
		}
	}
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
