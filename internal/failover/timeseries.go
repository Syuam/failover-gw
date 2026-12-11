package failover

import (
	"sync"
	"time"
)

// TimeSeriesBucket is one sampling slot of fleet-wide traffic shape.
// The dashboard renders these as success-rate / latency / volume curves
// without needing a metrics backend — the gateway samples itself.
type TimeSeriesBucket struct {
	At        time.Time        `json:"at"`
	Requests  int              `json:"requests"`
	Delivered int              `json:"delivered"`
	Failed    int              `json:"failed"`
	AvgMs     float64          `json:"avg_ms"`
	P95Ms     float64          `json:"p95_ms"`
	PerUp     map[string]int   `json:"per_upstream"` // delivered count per upstream
	SRPerUp   map[string]float64 `json:"sr_per_upstream,omitempty"`
}

// tsSampler accumulates request outcomes into rolling time buckets.
type tsSampler struct {
	mu      sync.Mutex
	bucket  time.Duration
	keep    int
	buckets []*tsAcc
}

type tsAcc struct {
	at        time.Time
	requests  int
	delivered int
	failed    int
	sumMs     float64
	lats      []float64
	perUp     map[string]int
	srPerUp   map[string]float64
}

func newTsSampler(bucket time.Duration, keep int) *tsSampler {
	if bucket <= 0 {
		bucket = 10 * time.Second
	}
	if keep <= 0 {
		keep = 360 // one hour at 10s buckets
	}
	return &tsSampler{bucket: bucket, keep: keep}
}

func (s *tsSampler) slot(at time.Time) *tsAcc {
	trunc := at.Truncate(s.bucket)
	if n := len(s.buckets); n > 0 && s.buckets[n-1].at.Equal(trunc) {
		return s.buckets[n-1]
	}
	acc := &tsAcc{at: trunc, perUp: map[string]int{}, srPerUp: map[string]float64{}}
	s.buckets = append(s.buckets, acc)
	if len(s.buckets) > s.keep {
		s.buckets = s.buckets[len(s.buckets)-s.keep:]
	}
	return acc
}

// observe records one request outcome; srPerUp is the current upstream
// success-rate snapshot attached per bucket for the curve view.
func (s *tsSampler) observe(at time.Time, upstream string, delivered bool, ms float64, srPerUp map[string]float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	acc := s.slot(at)
	acc.requests++
	if delivered {
		acc.delivered++
		acc.perUp[upstream]++
		acc.sumMs += ms
		if len(acc.lats) < 512 { // bounded reservoir for p95 approximation
			acc.lats = append(acc.lats, ms)
		}
	} else {
		acc.failed++
	}
	for k, v := range srPerUp {
		acc.srPerUp[k] = v
	}
}

// series exports the rolling window oldest-to-newest.
func (s *tsSampler) series(max int) []TimeSeriesBucket {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.buckets
	if max > 0 && len(items) > max {
		items = items[len(items)-max:]
	}
	out := make([]TimeSeriesBucket, 0, len(items))
	for _, a := range items {
		b := TimeSeriesBucket{
			At: a.at, Requests: a.requests, Delivered: a.delivered,
			Failed: a.failed, PerUp: map[string]int{}, SRPerUp: a.srPerUp,
		}
		for k, v := range a.perUp {
			b.PerUp[k] = v
		}
		if a.delivered > 0 {
			b.AvgMs = a.sumMs / float64(a.delivered)
			b.P95Ms = percentile95(a.lats)
		}
		out = append(out, b)
	}
	return out
}

func percentile95(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	sorted := append([]float64(nil), xs...)
	// insertion sort — tiny slices, no need for sort package cost here
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && sorted[j] < sorted[j-1]; j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}
	idx := int(float64(len(sorted)-1) * 0.95)
	return sorted[idx]
}
