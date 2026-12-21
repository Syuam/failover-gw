package failover

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// APIKey is one client credential. Keys authenticate at the gateway edge and
// scope which upstreams a caller may consume — the many-to-many binding table
// is the operator's lever for carving pools per customer tier.
type APIKey struct {
	ID        string    `json:"id"`   // SHA-256 handle, except for the one-time Create response
	Name      string    `json:"name"` // 中文备注
	Disabled  bool      `json:"disabled"`
	Bindings  []string  `json:"bindings"` // upstream names; empty = whole pool
	CreatedAt time.Time `json:"created_at"`
	// Models scopes which customer models this key may call, and per-model
	// routing overrides. Empty = every configured model with global routing.
	// A key with entries here may ONLY use these models — anything else is
	// rejected 403 before any upstream is touched.
	BreakerOff map[string]map[string]bool `json:"breaker_off,omitempty"` // independent of model allowlist
	Models     map[string]KeyModelScope   `json:"models,omitempty"`
}

// KeyModelScope is one model's key-specific routing carve-out:
//   - Upstreams, when non-empty, restricts the chain to that subset
//   - PriorityOverride re-points individual chain entries — the operator can
//     give this key a completely different failover order per upstream
type KeyModelScope struct {
	Attached         map[string]string `json:"attached,omitempty"` // opt-in candidate upstream -> pinned model
	Upstreams        []string          `json:"upstreams,omitempty"`
	PriorityOverride map[string]int    `json:"priority_override,omitempty"` // upstream name -> priority
}

// KeyDB commits mutations synchronously before they become visible to readers.
type KeyDB interface {
	SaveKey(APIKey) error
	DeleteKey(string) error
	LoadKeys() ([]APIKey, error)
}

// Each published key is immutable. Serialize writers separately so fsync
// never stalls authentication or concurrent dashboard reads.
type keyStore struct {
	write sync.Mutex
	mu    sync.RWMutex
	keys  map[string]*APIKey
	db    KeyDB
}

func newKeyStore() *keyStore { return &keyStore{keys: make(map[string]*APIKey)} }

// UseKeyDB must run before serving requests.
func (e *Engine) UseKeyDB(db KeyDB) error {
	items, err := db.LoadKeys()
	if err != nil {
		return err
	}
	s := newKeyStore()
	s.db = db
	for i := range items {
		s.keys[items[i].ID] = &items[i]
	}
	e.keys = s
	return nil
}

func KeyHandle(token string) string {
	sum := sha256.Sum256([]byte(token))
	return "kid-" + hex.EncodeToString(sum[:])
}

// Accept legacy admin requests using the original token, never the inverse.
func adminID(id string) string {
	if strings.HasPrefix(id, "fgw-") {
		return KeyHandle(id)
	}
	return id
}

func (s *keyStore) publish(k APIKey) error {
	if s.db != nil {
		if err := s.db.SaveKey(k); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.keys[k.ID] = &k
	s.mu.Unlock()
	return nil
}
func (s *keyStore) Create(name string) (*APIKey, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	token := "fgw-" + hex.EncodeToString(buf)
	k := APIKey{ID: KeyHandle(token), Name: name, CreatedAt: time.Now(), Bindings: []string{}}
	s.write.Lock()
	defer s.write.Unlock()
	if _, ok := s.Get(k.ID); ok {
		return nil, errors.New("key already exists")
	}
	if err := s.publish(k); err != nil {
		return nil, err
	}
	k.ID = token
	return &k, nil
}
func (s *keyStore) Get(id string) (*APIKey, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	k, ok := s.keys[id]
	return k, ok
}

var ErrKeyNotFound = errors.New("key not found")

func (s *keyStore) Update(id string, fn func(*APIKey)) error {
	s.write.Lock()
	defer s.write.Unlock()
	k, ok := s.Get(adminID(id))
	if !ok {
		return ErrKeyNotFound
	}
	next := k.clone()
	fn(&next)
	next.ID = k.ID
	return s.publish(next)
}
func (s *keyStore) Delete(id string) error {
	s.write.Lock()
	defer s.write.Unlock()
	id = adminID(id)
	if _, ok := s.Get(id); !ok {
		return ErrKeyNotFound
	}
	if s.db != nil {
		if err := s.db.DeleteKey(id); err != nil {
			return err
		}
	}
	s.mu.Lock()
	delete(s.keys, id)
	s.mu.Unlock()
	return nil
}
func (k *APIKey) clone() APIKey {
	cp := *k
	cp.BreakerOff = maps.Clone(k.BreakerOff)
	for m, disabled := range cp.BreakerOff {
		cp.BreakerOff[m] = maps.Clone(disabled)
	}
	cp.Bindings = append([]string{}, k.Bindings...)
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
			if len(sc.Attached) > 0 {
				nsc.Attached = map[string]string{}
				for u, v := range sc.Attached {
					nsc.Attached[u] = v
				}
			}
			cp.Models[m] = nsc
		}
	}
	return cp
}
func (s *keyStore) List() []APIKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]APIKey, 0, len(s.keys))
	for _, k := range s.keys {
		out = append(out, k.clone())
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

// SetBreaker never extends the key's model allowlist or upstream bindings.
func (e *Engine) SetBreaker(id, model, upstream string, enabled bool) error {
	s := e.keys
	s.write.Lock()
	defer s.write.Unlock()
	k, ok := s.Get(adminID(id))
	if !ok {
		return ErrKeyNotFound
	}
	sc := k.Models[model]
	if !k.allowsModel(model) || !k.allows(upstream) || (len(sc.Upstreams) > 0 && !slices.Contains(sc.Upstreams, upstream)) {
		return ErrUnavailable
	}
	for _, target := range e.withAttached(model, e.cfg.Targets(model), sc) {
		if target.Upstream != upstream {
			continue
		}
		next := k.clone()
		if enabled {
			delete(next.BreakerOff[model], upstream)
			if len(next.BreakerOff[model]) == 0 {
				delete(next.BreakerOff, model)
			}
		} else {
			if next.BreakerOff == nil {
				next.BreakerOff = map[string]map[string]bool{}
			}
			if next.BreakerOff[model] == nil {
				next.BreakerOff[model] = map[string]bool{}
			}
			next.BreakerOff[model][upstream] = true
		}
		return s.publish(next)
	}
	return ErrUnavailable
}
