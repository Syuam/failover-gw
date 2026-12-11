package failover

import (
	"encoding/json"
	"hash/fnv"
	"sync"
	"time"
)

// stickyMap remembers which upstream last delivered for each conversation.
// Upstream prompt caches make returning home dramatically cheaper than
// landing elsewhere — cached input tokens are billed at a fraction of full
// price — so stickiness is a cost mechanism first and a convenience second.
type stickyMap struct {
	mu sync.Mutex
	m  map[uint64]stickyEntry
	ttl time.Duration
}

type stickyEntry struct {
	upstream string
	expires  time.Time
	// betrayed lists upstreams that failed THIS conversation. Migration is
	// a one-way ticket: moving back would cost a second cache rebuild, so a
	// betrayed upstream is never volunteered to this thread again — even if
	// it recovers and retakes the fleet-wide leadership. New conversations
	// are unaffected: they never paid the migration cost.
	betrayed map[string]time.Time
}

func newStickyMap(ttl time.Duration) *stickyMap {
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	return &stickyMap{m: map[uint64]stickyEntry{}, ttl: ttl}
}

// sessionSeed derives a stable conversation key from the request body: the
// system prompt plus the first user message. Continuations of one thread
// share the same opening, so they hash alike; unrelated conversations do not.
// Returns 0 when the body carries no usable anchor.
func sessionSeed(body []byte) uint64 {
	var req struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return 0
	}
	h := fnv.New64a()
	used := false
	for _, m := range req.Messages {
		if m.Role != "system" && m.Role != "user" {
			continue
		}
		var text string
		if err := json.Unmarshal(m.Content, &text); err != nil {
			// array-shaped content: hash the raw parts in order
			text = string(m.Content)
		}
		h.Write([]byte(m.Role))
		h.Write([]byte{0})
		h.Write([]byte(text))
		h.Write([]byte{0xff})
		used = true
		if m.Role == "user" {
			break // first user message is enough anchor
		}
	}
	if !used {
		return 0
	}
	return h.Sum64()
}

// home returns the remembered upstream for this conversation, or "" when
// unknown or expired.
func (s *stickyMap) home(seed uint64, now time.Time) string {
	if seed == 0 {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[seed]
	if !ok || now.After(e.expires) {
		return ""
	}
	return e.upstream
}

// betrayedSet returns the live betrayal marks of this conversation.
func (s *stickyMap) betrayedSet(seed uint64, now time.Time) map[string]bool {
	out := map[string]bool{}
	if seed == 0 {
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[seed]
	if !ok {
		return out
	}
	for up, exp := range e.betrayed {
		if now.Before(exp) {
			out[up] = true
		}
	}
	return out
}

// record notes that upstream delivered for this conversation.
func (s *stickyMap) record(seed uint64, upstream string, now time.Time) {
	if seed == 0 || upstream == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[seed] = stickyEntry{upstream: upstream, expires: now.Add(s.ttl)}
}

// betray marks that upstream failed this conversation mid-thread. The mark
// lives as long as the home memory itself: while the thread is active the
// betrayal is remembered.
func (s *stickyMap) betray(seed uint64, upstream string, now time.Time) {
	if seed == 0 || upstream == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[seed]
	if !ok {
		e = stickyEntry{expires: now.Add(s.ttl)}
	}
	if e.betrayed == nil {
		e.betrayed = map[string]time.Time{}
	}
	e.betrayed[upstream] = now.Add(s.ttl)
	s.m[seed] = e
}

// forgive clears the betrayal mark — used when the thread voluntarily lands
// on the upstream again (meaning the migration back already happened and
// the cache cost is paid, so the mark no longer protects anything).
func (s *stickyMap) forgive(seed uint64, upstream string) {
	if seed == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.m[seed]; ok && e.betrayed != nil {
		delete(e.betrayed, upstream)
		s.m[seed] = e
	}
}

// isBetrayed reports whether this conversation has a live betrayal mark
// against the upstream.
func (s *stickyMap) isBetrayed(seed uint64, upstream string, now time.Time) bool {
	if seed == 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[seed]
	if !ok || e.betrayed == nil {
		return false
	}
	exp, ok := e.betrayed[upstream]
	return ok && now.Before(exp)
}

// StickyExport captures one conversation's memory for persistence.
type StickyExport struct {
	Seed        uint64            `json:"seed"`
	Upstream    string            `json:"upstream"`
	HomeMs      int64             `json:"home_ms"`      // ms of home TTL remaining
	BetrayedMs  map[string]int64  `json:"betrayed_ms"`  // upstream -> ms remaining
}

// Export returns all live conversation memories.
func (s *stickyMap) Export(now time.Time) []StickyExport {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]StickyExport, 0, len(s.m))
	for seed, e := range s.m {
		if now.After(e.expires) {
			continue
		}
		x := StickyExport{
			Seed:       seed,
			Upstream:   e.upstream,
			HomeMs:     e.expires.Sub(now).Milliseconds(),
			BetrayedMs: map[string]int64{},
		}
		for up, exp := range e.betrayed {
			if now.Before(exp) {
				x.BetrayedMs[up] = exp.Sub(now).Milliseconds()
			}
		}
		out = append(out, x)
	}
	return out
}

// Import restores conversation memories with their remaining lifetimes.
func (s *stickyMap) Import(items []StickyExport, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, it := range items {
		if it.Seed == 0 || it.Upstream == "" {
			continue
		}
		e := stickyEntry{
			upstream: it.Upstream,
			expires:  now.Add(time.Duration(it.HomeMs) * time.Millisecond),
		}
		if len(it.BetrayedMs) > 0 {
			e.betrayed = map[string]time.Time{}
			for up, ms := range it.BetrayedMs {
				if ms > 0 {
					e.betrayed[up] = now.Add(time.Duration(ms) * time.Millisecond)
				}
			}
		}
		s.m[it.Seed] = e
	}
}

// adminList projects live memories for the dashboard.
func (s *stickyMap) adminList(now time.Time) []StickyView {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]StickyView, 0, len(s.m))
	for seed, e := range s.m {
		if now.After(e.expires) {
			continue
		}
		v := StickyView{Seed: seed, Home: e.upstream, HomeTTL: e.expires.Sub(now).Seconds()}
		for up, exp := range e.betrayed {
			if now.Before(exp) {
				v.Betrayed = append(v.Betrayed, up)
			}
		}
		out = append(out, v)
	}
	return out
}

// sweep drops expired homes; called lazily on record.
func (s *stickyMap) sweep(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, e := range s.m {
		if now.After(e.expires) {
			delete(s.m, k)
		}
	}
}
