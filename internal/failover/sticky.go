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

// record notes that upstream delivered for this conversation.
func (s *stickyMap) record(seed uint64, upstream string, now time.Time) {
	if seed == 0 || upstream == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[seed] = stickyEntry{upstream: upstream, expires: now.Add(s.ttl)}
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
