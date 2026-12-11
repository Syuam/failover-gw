package failover

import "sync"

// upstreamStats is the measurement-driven view of each upstream: an EWMA of
// delivery success rate and of time to first effective byte. Unlike the
// cooldown breaker — which reacts to the latest failure — these scores carry
// long-memory evidence: an upstream that silently dies on a third of its
// hops is objectively worse than a stable one, and candidates with equal
// configured priority should be ordered by that evidence instead of blind
// static weight.
//
// Scores never cross priority tiers: priority is an operator decision about
// cost and quality, measurement only breaks ties inside a tier.
type upstreamStats struct {
	mu sync.Mutex
	m  map[string]*statEntry
}

type statEntry struct {
	sr       float64 // EWMA success rate, 0..1; starts optimistic at 1
	ttft     float64 // EWMA seconds to first effective byte; 0 = unknown
	n        uint64  // observations behind sr
	alpha    float64
	lastStep int // previous demotion verdict, for hysteresis deadband
}

func newUpstreamStats() *upstreamStats {
	return &upstreamStats{m: map[string]*statEntry{}}
}

func (s *upstreamStats) entry(name string) *statEntry {
	e, ok := s.m[name]
	if !ok {
		e = &statEntry{sr: 1, alpha: 0.25}
		s.m[name] = e
	}
	return e
}

// Observe records one judged hop outcome. success means visible content was
// delivered; ttftSeconds is the hop duration when meaningful (success only —
// a failure's duration says more about the window than about the upstream).
func (s *upstreamStats) Observe(name string, success bool, ttftSeconds float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entry(name)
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

// score returns success rate and mean ttft for ordering; ttft 0 means no data.
func (s *upstreamStats) score(name string) (sr, ttft float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[name]
	if !ok {
		return 1, 0
	}
	return e.sr, e.ttft
}

// betterThan reports whether upstream a should be tried before b on measured
// evidence. Success rate dominates; within noise the faster first byte wins.
func (s *upstreamStats) betterThan(a, b string) bool {
	sra, ta := s.score(a)
	srb, tb := s.score(b)
	// 5% deadband avoids flip-flopping on statistically identical providers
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
	// unknown tie: stable ordering by name keeps plans deterministic
	return a < b
}

// compositeScore folds reliability and speed into one 0..1-ish figure.
// Success rate dominates quadratically — a provider dying on a third of its
// hops must score far below a flawless slow one; latency only breaks roughly
// equal reliability, scaled against the fastest known first byte.
func (s *upstreamStats) compositeScore(name string) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[name]
	if !ok {
		return 1.0 // no evidence: innocent until measured guilty
	}
	sr := e.sr
	score := sr * sr
	if e.ttft > 0 {
		fastest := e.ttft
		for _, o := range s.m {
			if o.ttft > 0 && o.ttft < fastest {
				fastest = o.ttft
			}
		}
		ratio := fastest / e.ttft
		if ratio > 1 {
			ratio = 1
		}
		score *= 0.5 + 0.5*ratio
	}
	return score
}

// CompositeScore exports the measured composite score of one upstream.
func (s *upstreamStats) CompositeScore(name string) float64 { return s.compositeScore(name) }

// SR exports the measured EWMA success rate of one upstream.
func (s *upstreamStats) SR(name string) float64 {
	sr, _ := s.score(name)
	return sr
}

// demotionStep maps measured evidence onto discrete tier penalties with
// hysteresis: falling below 0.6 success costs one tier per step, climbing
// back requires 0.9 — the deadband in between keeps flapping providers from
// oscillating across the boundary.
func (e *statEntry) demotionStep() int {
	switch {
	case e.sr < 0.30:
		return 2
	case e.sr < 0.60:
		return 1
	case e.sr > 0.90:
		return 0
	default:
		return e.lastStep // deadband: keep the previous verdict
	}
}

// Demotion returns the tier penalty measured evidence imposes on this
// upstream, capped at maxEscape. Only penalizes — evidence never promotes an
// upstream above its configured ceiling.
func (s *upstreamStats) Demotion(name string, maxEscape int) int {
	if maxEscape <= 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[name]
	if !ok || e.n < 3 {
		return 0 // insufficient evidence: stay innocent
	}
	step := e.demotionStep()
	e.lastStep = step
	if step > maxEscape {
		step = maxEscape
	}
	return step
}

// Snapshot exports current scores for metrics and diagnostics.
func (s *upstreamStats) Snapshot() map[string][2]float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string][2]float64, len(s.m))
	for k, e := range s.m {
		out[k] = [2]float64{e.sr, e.ttft}
	}
	return out
}
