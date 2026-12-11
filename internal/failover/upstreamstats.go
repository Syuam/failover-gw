package failover

import (
	"math"
	"sync"
	"time"
)

// statPrior is the neutral evidence point decay relaxes toward: mostly
// innocent. It must sit below a proven-perfect record (1.0) so sustained
// health keeps its edge, yet high enough that a single old failure does not
// starve an upstream forever once the evidence has decayed.
const statPrior = 0.85

// upstreamStats is the measurement-driven view of each upstream: a EWMA of
// delivery success rate and of time to first effective byte, both decaying
// toward neutrality with a configurable half-life. The decay is what makes
// recovery possible at all — the weighted ordering would otherwise starve a
// once-bad upstream of the very traffic it needs to prove its recovery.
type upstreamStats struct {
	mu       sync.Mutex
	m        map[string]*statEntry
	halfLife time.Duration
}

type statEntry struct {
	sr       float64   // EWMA success rate, prior-decayed
	ttft     float64   // EWMA seconds to first effective byte; 0 = unknown
	n        uint64    // observations behind sr
	alpha    float64   // per-observation blend factor
	lastObs  time.Time // last observation timestamp, drives decay
}

func newUpstreamStats(halfLife time.Duration) *upstreamStats {
	if halfLife <= 0 {
		halfLife = 10 * time.Minute
	}
	return &upstreamStats{m: map[string]*statEntry{}, halfLife: halfLife}
}

func (s *upstreamStats) entry(name string) *statEntry {
	e, ok := s.m[name]
	if !ok {
		e = &statEntry{sr: 1, alpha: 0.25}
		s.m[name] = e
	}
	return e
}

// decay relaxes an entry toward the neutral prior as time passes without
// fresh evidence. Write-side application mutates the entry and re-bases the
// decay clock; read paths use decayedValue instead so that observation can
// never perturb the evidence itself.
func (s *upstreamStats) decay(e *statEntry, now time.Time) {
	e.sr = s.decayedValue(e, now)
	e.lastObs = now
}

// decayedValue computes what sr looks like at time now WITHOUT mutating the
// entry. Read paths must use this: a read that reset the decay clock would
// freeze evidence whenever it is observed more often than the half-life.
func (s *upstreamStats) decayedValue(e *statEntry, now time.Time) float64 {
	if e.lastObs.IsZero() {
		return e.sr
	}
	dt := now.Sub(e.lastObs).Seconds()
	if dt <= 0 {
		return e.sr
	}
	k := math.Pow(0.5, dt/s.halfLife.Seconds())
	return statPrior + (e.sr-statPrior)*k
}

// observeAt records one judged hop outcome at time now.
func (s *upstreamStats) observeAt(name string, success bool, ttftSeconds float64, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entry(name)
	s.decay(e, now)
	if success {
		e.sr = e.sr*(1-e.alpha) + e.alpha
	} else {
		e.sr = e.sr * (1 - e.alpha)
	}
	e.n++
	if success && ttftSeconds > 0 {
		if e.ttft == 0 {
			e.ttft = ttftSeconds
		} else {
			e.ttft = e.ttft*(1-e.alpha) + ttftSeconds*e.alpha
		}
	}
}

// Observe records a judged hop outcome using the current time.
func (s *upstreamStats) Observe(name string, success bool, ttftSeconds float64) {
	s.observeAt(name, success, ttftSeconds, time.Now())
}

// scoreAt returns success rate and mean ttft for ordering at time now.
func (s *upstreamStats) scoreAt(name string, now time.Time) (sr, ttft float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[name]
	if !ok {
		return 1, 0
	}
	return s.decayedValue(e, now), e.ttft
}

// SR exports the measured success rate of one upstream.
func (s *upstreamStats) SR(name string) float64 {
	sr, _ := s.scoreAt(name, time.Now())
	return sr
}

// betterThan reports whether upstream a should be tried before b on measured
// evidence. Success rate dominates; within noise the faster first byte wins.
func (s *upstreamStats) betterThan(a, b string) bool {
	now := time.Now()
	sra, ta := s.scoreAt(a, now)
	srb, tb := s.scoreAt(b, now)
	if sra > srb+0.05 {
		return true
	}
	if srb > sra+0.05 {
		return false
	}
	if ta > 0 && tb > 0 {
		if ta < tb*0.8 {
			return true
		}
		if tb < ta*0.8 {
			return false
		}
	}
	return a < b
}

// compositeScore folds reliability and speed into one 0..1-ish figure.
func (s *upstreamStats) compositeScore(name string) float64 {
	sr, ttft := s.scoreAt(name, time.Now())
	score := sr * sr
	if ttft > 0 {
		s.mu.Lock()
		fastest := ttft
		for _, o := range s.m {
			if o.ttft > 0 && o.ttft < fastest {
				fastest = o.ttft
			}
		}
		s.mu.Unlock()
		ratio := fastest / ttft
		if ratio > 1 {
			ratio = 1
		}
		score *= 0.5 + 0.5*ratio
	}
	return score
}

// CompositeScore exports the measured composite score of one upstream.
func (s *upstreamStats) CompositeScore(name string) float64 { return s.compositeScore(name) }

// StatsExport captures one upstream's evidence for persistence.
type StatsExport struct {
	Name  string  `json:"name"`
	SR    float64 `json:"sr"`
	TTFT  float64 `json:"ttft"`
	N     uint64  `json:"n"`
	AgeMs int64   `json:"age_ms"` // ms since the last observation, for correct decay resume
}

// Export returns the evidence table for persistence.
func (s *upstreamStats) Export(now time.Time) []StatsExport {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]StatsExport, 0, len(s.m))
	for name, e := range s.m {
		var age int64
		if !e.lastObs.IsZero() {
			age = now.Sub(e.lastObs).Milliseconds()
		}
		out = append(out, StatsExport{Name: name, SR: e.sr, TTFT: e.ttft, N: e.n, AgeMs: age})
	}
	return out
}

// Import restores evidence. The age is re-applied so decay resumes seamlessly
// — evidence that was already fading keeps fading rather than freezing at
// snapshot time.
func (s *upstreamStats) Import(items []StatsExport, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, it := range items {
		if it.Name == "" {
			continue
		}
		s.m[it.Name] = &statEntry{
			sr:      it.SR,
			ttft:    it.TTFT,
			n:       it.N,
			alpha:   0.25,
			lastObs: now.Add(-time.Duration(it.AgeMs) * time.Millisecond),
		}
	}
}

// Snapshot exports current scores for metrics and diagnostics.
func (s *upstreamStats) Snapshot() map[string][2]float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	out := make(map[string][2]float64, len(s.m))
	for k, e := range s.m {
		out[k] = [2]float64{s.decayedValue(e, now), e.ttft}
	}
	return out
}
