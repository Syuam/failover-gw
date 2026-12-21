package failover

import (
	"strings"
	"sync"
	"time"
)

const (
	windowSeconds      = 30
	minSamples         = 20
	lowTrafficFailures = 5
	recoverySuccesses  = 3
)

// Fixed memory per upstream/model. Count only conclusive, completed hops.
type sampleBucket struct {
	second     int64
	total, bad int
}
type healthState struct {
	fails      int // consecutive trips, not failed hops
	until      time.Time
	generation uint64
	buckets    [windowSeconds]sampleBucket
	streak     int
	recovered  int
	probing    bool
	probeSince time.Time
	earlyUsed  bool
}
type Health struct {
	mu                  sync.Mutex
	base, max, probeTTL time.Duration
	m                   map[string]*healthState
	seq                 uint64
}
type healthTicket struct {
	name       string
	generation uint64
	probe      bool
}
type transition struct {
	cooldown  time.Duration
	recovered bool
	trips     int
}

func NewHealth(base, max, probeTTL time.Duration) *Health {
	if base <= 0 {
		base = 10 * time.Second
	}
	if max < base {
		max = maxDuration(base, time.Minute)
	}
	if probeTTL <= 0 {
		probeTTL = 6 * time.Minute
	}
	return &Health{base: base, max: max, probeTTL: probeTTL, m: make(map[string]*healthState)}
}
func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}
func (h *Health) Admit(name string, now time.Time) (bool, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.m[name]
	if s == nil || s.fails == 0 {
		return true, false
	}
	if now.Before(s.until) {
		return false, true
	}
	return true, s.probing && now.Before(s.probeSince.Add(h.probeTTL))
}

// Re-check at dispatch, including stale plans and all-cooling fallback.
func (h *Health) begin(name string, now time.Time, fallback bool) (healthTicket, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.m[name]
	if s == nil {
		h.seq++
		s = &healthState{generation: h.seq}
		h.m[name] = s
	}
	if s.fails > 0 {
		if s.probing && now.Before(s.probeSince.Add(h.probeTTL)) {
			return healthTicket{}, false
		}
		if now.Before(s.until) {
			if !fallback || s.earlyUsed {
				return healthTicket{}, false
			}
			s.earlyUsed = true
		}
		h.seq++
		s.generation = h.seq
		s.probing = true
		s.probeSince = now
	}
	return healthTicket{name, s.generation, s.fails > 0}, true
}
func (s *healthState) record(now time.Time, bad bool) bool {
	sec := now.Unix()
	b := &s.buckets[sec%windowSeconds]
	if b.second != sec {
		*b = sampleBucket{second: sec}
	}
	b.total++
	if !bad {
		s.streak = 0
	} else {
		b.bad++
		s.streak++
	}
	total, failed := 0, 0
	for i := range s.buckets {
		v := &s.buckets[i]
		if v.second > sec-windowSeconds && v.second <= sec {
			total += v.total
			failed += v.bad
		}
	}
	// Two independent gates. Only judged completions advance the streak;
	// a real success resets it even when the previous failure was hours ago.
	return s.streak >= lowTrafficFailures || (total >= minSamples && 2*failed >= total)
}
func (h *Health) finish(t healthTicket, now time.Time, success, ignore bool) transition {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.m[t.name]
	if s == nil || s.generation != t.generation {
		return transition{}
	}
	if t.probe {
		if !s.probing {
			return transition{}
		}
		s.probing = false
		if ignore {
			return transition{}
		}
		if success {
			s.recovered++
			if s.recovered >= recoverySuccesses {
				delete(h.m, t.name)
				return transition{recovered: true}
			}
			return transition{}
		}
		s.recovered = 0
		// A single early fallback cannot extend the current cooldown.
		if now.Before(s.until) {
			return transition{}
		}
	} else {
		if ignore || !s.record(now, !success) {
			return transition{}
		}
	}
	return h.trip(t.name, now, s.fails+1)
}
func (h *Health) trip(name string, now time.Time, trips int) transition {
	d := h.base
	for i := 1; i < trips && d < h.max; i++ {
		if d > h.max/2 {
			d = h.max
			break
		}
		d *= 2
	}
	h.seq++
	h.m[name] = &healthState{generation: h.seq, fails: trips, until: now.Add(d)}
	return transition{cooldown: d, trips: trips}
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
		if st.fails == 0 {
			continue
		}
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
		h.seq++
		h.m[it.Name] = &healthState{generation: h.seq,
			fails: it.Fails,
			until: now.Add(min(time.Duration(it.CoolingMs)*time.Millisecond, h.max)),
		}
	}
}

// Snapshot returns "upstream -> state" for /healthz style reporting.
func (h *Health) Snapshot(now time.Time) map[string]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]string, len(h.m))
	for name, st := range h.m {
		if st.fails == 0 {
			continue
		}
		// Health reports expose the affected model, never the circuit digest.
		if i := strings.LastIndex(name, "|kid-"); i >= 0 && len(name)-i == 69 {
			name = name[:i]
		}
		if now.Before(st.until) {
			out[name] = "cooling until " + st.until.UTC().Format(time.RFC3339)
		} else if out[name] == "" {
			out[name] = "half-open"
		}
	}
	return out
}
