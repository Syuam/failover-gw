package failover

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

// Only read while the source buffer is owned by this call. Avoid copying a
// multi-MiB prompt into RawMessage or expanding the replay placeholders.
type anchorBytes []byte

func (p *anchorBytes) UnmarshalJSON(b []byte) error { *p = b; return nil }
func anchorHash(kind string, parts ...[]byte) uint64 {
	h := sha256.New()
	h.Write([]byte(kind))
	var size [8]byte
	for _, p := range parts {
		binary.BigEndian.PutUint64(size[:], uint64(len(p)))
		h.Write(size[:])
		h.Write(p)
	}
	return binary.BigEndian.Uint64(h.Sum(nil))
}
func sessionSeed(body []byte) uint64 {
	var a struct {
		Messages, Input, System, Instructions, User, Conversation, Metadata anchorBytes
		Cache                                                               anchorBytes `json:"prompt_cache_key"`
	}
	if json.Unmarshal(body, &a) != nil {
		return 0
	}
	var meta struct {
		Session anchorBytes `json:"session_id"`
		User    anchorBytes `json:"user_id"`
	}
	if len(a.Metadata) > 0 {
		_ = json.Unmarshal(a.Metadata, &meta)
	}
	// Shared gateway keys identify groups, not individual end users.
	for i, k := range []anchorBytes{a.Conversation, meta.Session, a.Cache} {
		if len(k) > 2 && len(k) <= 1024 && k[0] == '"' && len(bytes.TrimSpace(k[1:len(k)-1])) > 0 {
			return anchorHash("id"+strconv.Itoa(i), a.User, meta.User, k)
		}
	}
	list := a.Messages
	if len(list) == 0 {
		list = a.Input
	}
	if len(list) < 3 {
		return 0
	}
	if list[0] == '"' {
		return anchorHash("text", a.User, meta.User, a.Instructions, list)
	}
	if list[0] != '[' {
		return 0
	}
	// Input has already passed JSON validation. Locate top-level elements
	// without Decoder's unbounded read-ahead buffer for individual tool calls.
	start, depth, quoted := 1, 0, false
	var sys anchorBytes
	for i := 1; i < len(list); i++ {
		c := list[i]
		if quoted {
			if c == '\\' {
				i++
			} else if c == '"' {
				quoted = false
			}
			continue
		}
		switch c {
		case '"':
			quoted = true
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		case ',':
		}
		if !(c == ',' && depth == 0 || depth < 0) {
			continue
		}
		var m struct{ Role, Content anchorBytes }
		err := json.Unmarshal(list[start:i], &m)
		start = i + 1
		if err != nil || len(m.Content) < 3 || bytes.Equal(m.Content, []byte("null")) {
			continue
		}
		switch string(m.Role) {
		case `"system"`, `"developer"`:
			if sys == nil {
				sys = m.Content
			}
		case `"user"`:
			return anchorHash("opening", a.User, meta.User, a.System, a.Instructions, sys, m.Content)
		}
	}
	return 0
}
func scopedSeed(r *http.Request, seed uint64, model, caller string) uint64 {
	for _, key := range []string{"Session_id", "Session-Id", "X-Session-Id", "Conversation_id", "Conversation-Id"} {
		if v := r.Header.Get(key); len(v) >= 8 && len(v) <= 512 {
			seed = anchorHash("session-header", []byte(v))
			break
		}
	}
	if seed == 0 {
		return 0
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], seed)
	return anchorHash("scope", []byte(caller), []byte(model), []byte(r.URL.Path), b[:])
}

type affinityControl struct {
	disabled       atomic.Bool
	eligible, hits atomic.Uint64
	revision       uint64
	loaded         bool
}
type affinitySetting struct {
	Disabled bool
	Revision uint64
}

func (e *Engine) affinityPath() string {
	if e.windows.path == "" {
		return ""
	}
	return e.windows.path + ".affinity"
}
func (e *Engine) loadAffinity() {
	c := &e.sticky.control
	if c.loaded {
		return
	}
	c.loaded = true
	if path := e.affinityPath(); path != "" {
		b, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			return
		}
		var x affinitySetting
		if err != nil || json.Unmarshal(b, &x) != nil || x.Revision == 0 {
			e.log.Error("invalid affinity control, disabling sticky routing")
			c.disabled.Store(true)
			return
		}
		c.revision = x.Revision
		c.disabled.Store(x.Disabled)
	}
}
func (e *Engine) StickyAdmin(w http.ResponseWriter, r *http.Request) {
	s := e.sticky
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	c := &s.control
	ttl := e.cfg.StickyTTL.D()
	version := func() string { return strconv.FormatUint(c.revision, 10) + ":" + ttl.String() }
	if r.Method == "PUT" {
		var change struct {
			Enabled *bool  `json:"enabled"`
			Version string `json:"version"`
		}
		if decodeWindows(http.MaxBytesReader(w, r.Body, 1024), &change) != nil || change.Enabled == nil || ttl <= 0 || e.affinityPath() == "" {
			http.Error(w, "invalid sticky control", 400)
			return
		}
		if change.Version != version() {
			http.Error(w, "stale version", 409)
			return
		}
		x := affinitySetting{!*change.Enabled, c.revision + 1}
		if err := writeWindowFile(e.affinityPath(), x); err != nil {
			http.Error(w, "persist failed", 500)
			return
		}
		c.disabled.Store(x.Disabled)
		c.revision = x.Revision
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	hits := c.hits.Load()
	json.NewEncoder(w).Encode(map[string]any{"sticky": e.AdminSticky(), "enabled": ttl > 0 && !c.disabled.Load(), "ttl_seconds": int64(ttl / time.Second), "eligible": c.eligible.Load(), "hits": hits, "version": version()})
}
