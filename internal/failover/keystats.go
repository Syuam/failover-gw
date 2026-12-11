package failover

import (
	"math"
	"sync"
	"time"
)

// keyStats tracks per-key, per-upstream delivery evidence with the same EWMA
// shape as the global scores. Per-key data exists so one tenant's bad
// experience never poisons another tenant's routing — and the matrix view
// shows exactly which upstream serves which key well.
//
// Cold start: keys with insufficient history fall back to the global score
// for that upstream, so a brand-new key inherits fleet wisdom instead of
// starting blind.
type keyStats struct {
	mu       sync.Mutex
	m        map[string]map[string]*keyStatEntry // key -> upstream -> entry
	halfLife time.Duration
	alpha    float64
}

type keyStatEntry struct {
	sr      float64
	ttft    float64
	n       uint64
	lastObs time.Time
}

func newKeyStats(halfLife time.Duration) *keyStats {
	if halfLife <= 0 {
		halfLife = 10 * time.Minute
	}
	return &keyStats{m: map[string]map[string]*keyStatEntry{}, halfLife: halfLife, alpha: 0.25}
}

func (ks *keyStats) decayedSR(e *keyStatEntry, now time.Time) float64 {
	if e.lastObs.IsZero() {
		return e.sr
	}
	dt := now.Sub(e.lastObs).Seconds()
	if dt <= 0 {
		return e.sr
	}
	k := math.Pow(0.5, dt/ks.halfLife.Seconds())
	return statPrior + (e.sr-statPrior)*k
}

// Observe records one judged outcome for this key on this upstream.
func (ks *keyStats) Observe(key, upstream string, success bool, ttft float64) {
	ks.mu.Lock()
	defer ks.mu.Unlock()
	rows, ok := ks.m[key]
	if !ok {
		rows = map[string]*keyStatEntry{}
		ks.m[key] = rows
	}
	e, ok := rows[upstream]
	if !ok {
		e = &keyStatEntry{sr: 1}
		rows[upstream] = e
	}
	now := time.Now()
	e.sr = ks.decayedSR(e, now)
	if success {
		e.sr = e.sr*(1-ks.alpha) + ks.alpha
		if ttft > 0 {
			if e.ttft == 0 {
				e.ttft = ttft
			} else {
				e.ttft = e.ttft*(1-ks.alpha) + ttft*ks.alpha
			}
		}
	} else {
		e.sr = e.sr * (1 - ks.alpha)
	}
	e.n++
	e.lastObs = now
}

// sr returns the per-key success rate and whether enough evidence exists.
func (ks *keyStats) sr(key, upstream string) (float64, bool) {
	ks.mu.Lock()
	defer ks.mu.Unlock()
	rows, ok := ks.m[key]
	if !ok {
		return 0, false
	}
	e, ok := rows[upstream]
	if !ok || e.n < 2 {
		return 0, false
	}
	return ks.decayedSR(e, time.Now()), true
}

// KeyMatrixRow is one key's per-upstream dashboard row.
type KeyMatrixRow struct {
	Key      string                  `json:"key"`
	Name     string                  `json:"name"`
	Upstreams []KeyUpstreamCell      `json:"upstreams"`
}

type KeyUpstreamCell struct {
	Upstream    string  `json:"upstream"`
	SuccessRate float64 `json:"success_rate"`
	HasEvidence bool    `json:"has_evidence"`
	EffRank     float64 `json:"effective_rank"`
	Allowed     bool    `json:"allowed"`
}
