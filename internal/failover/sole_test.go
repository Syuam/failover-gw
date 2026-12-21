package failover

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
)

func TestRouteBreakerSwitch(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("X-Failover-Breaker", "off")
		w.WriteHeader(503)
	}))
	defer s.Close()
	cfg := testConfig(t, s.URL, s.URL, time.Second, time.Second)
	cfg.CooldownBase = config.Duration(time.Minute)
	cfg.CooldownMax = cfg.CooldownBase
	both := cfg.Models["m"]
	cfg.Models["m"] = both[:1]
	e := newTestEngine(t, cfg)
	key := e.breakerKey(both[0])
	k, err := e.keys.Create("one")
	if err != nil {
		t.Fatal(err)
	}
	id := KeyHandle(k.ID)
	scoped := e.scopedHealth(both[0], id, "m")
	request := func(off bool) {
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		r.Header.Set("Authorization", "Bearer "+k.ID)
		w := httptest.NewRecorder()
		e.ServeHTTP(w, r)
		if w.Code != 502 || (w.Header().Get("X-Failover-Breaker") == "off") != off {
			t.Fatal(w.Code, w.Header(), w.Body)
		}
	}
	if e.SetBreaker(id, "m", "b", false) != ErrUnavailable {
		t.Fatal("unbound route accepted")
	}
	if err := e.SetBreaker(id, "m", "a", false); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		request(true)
		if ok, _ := e.health.Admit(scoped, time.Now()); !ok {
			t.Fatal("disabled route entered cooldown")
		}
	}
	tripForTest(t, e.health, key, time.Now())
	request(true)
	if p := e.plan(both, 0, time.Now()); len(p) != 1 || p[0].up.Name != "b" {
		t.Fatal("other callers lost shared breaker")
	}
	if p := e.planWithBreakers(both, 0, time.Now(), map[string]bool{"a": true}); len(p) != 2 || !p[0].breakerOff || p[1].breakerOff {
		t.Fatal("channel isolation")
	}
	before, _ := e.keys.Get(id)
	if err := e.SetBreaker(id, "m", "a", true); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(before)
	var saved APIKey
	if err := json.Unmarshal(b, &saved); err != nil || !saved.BreakerOff["m"]["a"] || len(saved.Models) != 0 {
		t.Fatal("snapshot or allowlist changed")
	}
	for i := 0; i < 3; i++ {
		observeTest(t, e.health, key, time.Now().Add(2*time.Minute), true)
	}
	for i := 0; i < 5; i++ {
		request(false)
	}
	if ok, _ := e.health.Admit(scoped, time.Now()); ok || calls.Load() != 9 {
		t.Fatal("single supplier must respect enabled switch", calls.Load())
	}
}
