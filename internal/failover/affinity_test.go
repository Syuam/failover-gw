package failover

import (
	"fmt"
	"github.com/Syuam/failover-gw/internal/config"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAffinityAnchors(t *testing.T) {
	for _, pair := range [][2]string{
		{`{"input":[{"type":"message","role":"user","content":[{"text":"a\"[{]"}]}]}`, `{"input":[{"type":"message","role":"user","content":[{"text":"a\"[{]"}]},{"role":"assistant","content":"new"}]}`},
		{`{"prompt_cache_key":"abc","input":"x"}`, `{"prompt_cache_key":"abc","input":"z"}`},
		{`{"system":"test","messages":[{"role":"user","content":"hello"}]}`, `{"system":"test","messages":[{"role":"user","content":"hello"},{"role":"user","content":"bye"}]}`},
	} {
		a, b := sessionSeed([]byte(pair[0])), sessionSeed([]byte(pair[1]))
		if a == 0 || a != b {
			t.Fatal(pair)
		}
	}
	r := httptest.NewRequest("POST", "/v1/responses", nil)
	r.Header.Set("Session_id", "test-session-id")
	a := scopedSeed(r, 0, "m", "k")
	if a == 0 || a != scopedSeed(r, 999, "m", "k") || a == scopedSeed(r, 0, "m", "other") || a == scopedSeed(r, 0, "other", "k") {
		t.Fatal("isolation")
	}
	if sessionSeed([]byte(`{"messages":[{"role":"system","content":"shared"}]}`)) != 0 {
		t.Fatal("system only")
	}
}
func TestAffinitySpoolAndControl(t *testing.T) {
	var ca, cb atomic.Int32
	a := sseUpstream(t, &ca, "A")
	defer a.Close()
	b := sseUpstream(t, &cb, "B")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, 10*time.Second, 10*time.Second)
	cfg.StickyTTL = config.Duration(30 * time.Minute)
	cfg.StickyMargin = 1
	cfg.SpoolDir, cfg.SpoolMaxMiB, cfg.SpoolWorkers, cfg.AdmissionUnits = t.TempDir(), 64, 1, 48
	e := newTestEngine(t, cfg)
	path := t.TempDir() + "/policy"
	e.LoadWindows(path)
	const url = "/v1/chat/completions"
	small := `{"model":"m","stream":true,"messages":[{"role":"user","content":"first message"}]}`
	key := scopedSeed(httptest.NewRequest("POST", url, nil), sessionSeed([]byte(small)), "m", "")
	e.sticky.record(key, "b", time.Now().Add(-time.Minute))
	fire := func(body, want string) {
		t.Helper()
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest("POST", url, strings.NewReader(body)))
		if rec.Code != 200 || rec.Header().Get("X-Failover-Upstream") != want {
			t.Fatalf("got %d %v, want %s", rec.Code, rec.Header(), want)
		}
	}
	fire(small, "b")
	fire(small[:len(small)-2]+`,{"role":"user","content":"`+strings.Repeat("q", 5<<20)+`"}]}`, "b")
	if e.sticky.control.hits.Load() != 2 || e.AdminSticky()[0].HomeTTL < 1790 {
		t.Fatal("hits/renewal")
	}
	change := func(expected int) {
		w := httptest.NewRecorder()
		e.StickyAdmin(w, httptest.NewRequest(http.MethodPut, "/", strings.NewReader(fmt.Sprintf(`{"enabled":false,"version":"0:%s"}`, 30*time.Minute))))
		if w.Code != expected {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	change(200)
	change(409)
	fire(small, "a")
	e2 := newTestEngine(t, cfg)
	e2.LoadWindows(path)
	if !e2.sticky.control.disabled.Load() {
		t.Fatal("lost setting")
	}
}
