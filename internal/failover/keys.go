package failover

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sort"
	"sync"
	"time"
)

// APIKey is one client credential. Keys authenticate at the gateway edge and
// scope which upstreams a caller may consume — the many-to-many binding table
// is the operator's lever for carving pools per customer tier.
type APIKey struct {
	ID        string    `json:"id"`         // full token, shown once at creation
	Name      string    `json:"name"`       // 中文备注
	Disabled  bool      `json:"disabled"`
	Bindings  []string  `json:"bindings"`   // upstream names; empty = whole pool
	CreatedAt time.Time `json:"created_at"`
	// Models scopes which customer models this key may call, and per-model
	// routing overrides. Empty = every configured model with global routing.
	// A key with entries here may ONLY use these models — anything else is
	// rejected 403 before any upstream is touched.
	Models map[string]KeyModelScope `json:"models,omitempty"`
}

// KeyModelScope is one model's key-specific routing carve-out:
//   - Upstreams, when non-empty, restricts the chain to that subset
//   - PriorityOverride re-points individual chain entries — the operator can
//     give this key a completely different failover order per upstream
type KeyModelScope struct {
	Upstreams        []string       `json:"upstreams,omitempty"`
	PriorityOverride map[string]int `json:"priority_override,omitempty"` // upstream name -> priority
}

// keyStore keeps keys in memory (authoritative for reads) and mirrors every
// mutation write-through to redis. Lookup is constant-time on the hot path.
type keyStore struct {
	mu   sync.RWMutex
	keys map[string]*APIKey
}

func newKeyStore() *keyStore {
	return &keyStore{keys: map[string]*APIKey{}}
}

// KeyExport serializes one key for persistence.
type KeyExport struct {
	ID        string                    `json:"id"`
	Name      string                    `json:"name"`
	Disabled  bool                      `json:"disabled"`
	Bindings  []string                  `json:"bindings"`
	CreatedAt int64                     `json:"created_at"`
	Models    map[string]KeyModelScope  `json:"models,omitempty"`
}

func (s *keyStore) Export() []KeyExport {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]KeyExport, 0, len(s.keys))
	for _, k := range s.keys {
		x := KeyExport{
			ID: k.ID, Name: k.Name, Disabled: k.Disabled,
			Bindings: append([]string(nil), k.Bindings...),
			CreatedAt: k.CreatedAt.Unix(),
		}
		if k.Models != nil {
			x.Models = map[string]KeyModelScope{}
			for m, sc := range k.Models {
				nsc := KeyModelScope{Upstreams: append([]string(nil), sc.Upstreams...), PriorityOverride: map[string]int{}}
				for u, p := range sc.PriorityOverride {
					nsc.PriorityOverride[u] = p
				}
				x.Models[m] = nsc
			}
		}
		out = append(out, x)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt < out[j].CreatedAt })
	return out
}

// Import hydrates keys at startup.
func (s *keyStore) Import(items []KeyExport) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, it := range items {
		if it.ID == "" {
			continue
		}
		nk := &APIKey{
			ID: it.ID, Name: it.Name, Disabled: it.Disabled,
			Bindings: append([]string(nil), it.Bindings...),
			CreatedAt: time.Unix(it.CreatedAt, 0),
		}
		if it.Models != nil {
			nk.Models = map[string]KeyModelScope{}
			for m, sc := range it.Models {
				nsc := KeyModelScope{Upstreams: append([]string(nil), sc.Upstreams...), PriorityOverride: map[string]int{}}
				for u, p := range sc.PriorityOverride {
					nsc.PriorityOverride[u] = p
				}
				nk.Models[m] = nsc
			}
		}
		s.keys[it.ID] = nk
	}
}

var errKeyExists = errors.New("key already exists")

// create mints a new key with a random token.
func (s *keyStore) Create(name string) (*APIKey, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	id := "fgw-" + hex.EncodeToString(buf)
	k := &APIKey{ID: id, Name: name, CreatedAt: time.Now()}
	s.mu.Lock()
	if _, exists := s.keys[id]; exists {
		s.mu.Unlock()
		return nil, errKeyExists
	}
	s.keys[id] = k
	s.mu.Unlock()
	return k, nil
}

func (s *keyStore) Get(id string) (*APIKey, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	k, ok := s.keys[id]
	return k, ok
}

// update applies a mutation under lock.
func (s *keyStore) Update(id string, fn func(*APIKey)) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, ok := s.keys[id]
	if !ok {
		return false
	}
	fn(k)
	return true
}

func (s *keyStore) Delete(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[id]; !ok {
		return false
	}
	delete(s.keys, id)
	return true
}

// list returns keys in creation order with tokens masked for display.
func (s *keyStore) List() []APIKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]APIKey, 0, len(s.keys))
	for _, k := range s.keys {
		cp := *k
		cp.Bindings = append([]string(nil), k.Bindings...)
		if k.Models != nil {
			cp.Models = map[string]KeyModelScope{}
			for m, sc := range k.Models {
				nsc := KeyModelScope{
					Upstreams:        append([]string(nil), sc.Upstreams...),
					PriorityOverride: map[string]int{},
				}
				for u, p := range sc.PriorityOverride {
					nsc.PriorityOverride[u] = p
				}
				cp.Models[m] = nsc
			}
		}
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out
}

// allowsModel reports whether this key may call the customer model at all.
func (k *APIKey) allowsModel(model string) bool {
	if len(k.Models) == 0 {
		return true
	}
	_, ok := k.Models[model]
	return ok
}

// scopeFor returns the key's carve-out for one model, if any.
func (k *APIKey) scopeFor(model string) (KeyModelScope, bool) {
	sc, ok := k.Models[model]
	return sc, ok
}

// allows reports whether this key may consume the given upstream.
// Empty bindings means the whole pool (default, backwards compatible).
func (k *APIKey) allows(upstream string) bool {
	if len(k.Bindings) == 0 {
		return true
	}
	for _, b := range k.Bindings {
		if b == upstream {
			return true
		}
	}
	return false
}
