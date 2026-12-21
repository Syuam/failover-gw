package failover

import (
	"github.com/Syuam/failover-gw/internal/config"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestGroupModelCircuit(t *testing.T) {
	var bad, good atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bad.Add(1)
		w.Header().Set("X-Failover-Scope", "fake")
		w.WriteHeader(502)
	}))
	defer a.Close()
	b := sseUpstream(t, &good, "rescued")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
	cfg.CooldownBase = config.Duration(time.Minute)
	cfg.CooldownMax = cfg.CooldownBase
	cfg.MasterKey = "test"
	cfg.PriorityWeight = 0
	cfg.Models["alias"] = cfg.Models["m"]
	cfg.Models["alone"] = cfg.Models["m"][:1]
	e := newTestEngine(t, cfg)
	k, err := e.keys.Create("first")
	if err != nil {
		t.Fatal(err)
	}
	j, err := e.keys.Create("second")
	if err != nil {
		t.Fatal(err)
	}
	call := func(token, model string, code int, want string) {
		t.Helper()
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"`+model+`","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		e.ServeHTTP(w, r)
		if w.Code != code || w.Header().Get("X-Failover-Scope") != want {
			t.Fatal(model, w.Code, w.Header())
		}
	}
	for range 5 {
		call(k.ID, "m", 200, "")
	}
	call(k.ID, "m", 200, "")
	if bad.Load() != 5 || good.Load() != 6 {
		t.Fatal(bad.Load(), good.Load())
	}
	call(j.ID, "m", 200, "")
	call(k.ID, "alias", 200, "")
	call("test", "m", 200, "")
	if bad.Load() != 8 {
		t.Fatal("cross-group or cross-model block", bad.Load())
	}
	call(k.ID, "alone", 502, "model")
	call("wrong", "m", 401, "")
	call(k.ID, "missing", 404, "")
	items := e.health.Export(time.Now())
	if len(items) != 1 || strings.Contains(items[0].Name, k.ID) {
		t.Fatal("persistence isolation")
	}
	for _, u := range e.AdminUpstreams() {
		if u.Name == "a" && !strings.HasPrefix(u.Health, "partial: m cooling") {
			t.Fatal(u.Health)
		}
	}
}
func TestStreakOnlyJudgedOutcomes(t *testing.T) {
	h := NewHealth(0, 0, 0)
	now := time.Now()
	for i := 0; i < 10; i++ {
		v := observeTest(t, h, "a", now, i == 4)
		if (v.cooldown > 0) != (i == 9) {
			t.Fatal(i)
		}
		now = now.Add(4 * time.Minute)
	}
	for i := 0; i < 19; i++ {
		observeTest(t, h, "b", now, i%2 == 0)
	}
	if observeTest(t, h, "b", now.Add(31*time.Second), false).cooldown != 0 {
		t.Fatal("expired ratio")
	}
}
