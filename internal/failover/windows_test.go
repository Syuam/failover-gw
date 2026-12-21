package failover

import (
	"bytes"
	"encoding/json"
	"github.com/Syuam/failover-gw/internal/config"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func putWindows(t *testing.T, e *Engine, v windowRevision, want int) {
	t.Helper()
	b, _ := json.Marshal(v)
	w := httptest.NewRecorder()
	e.AdminWindows(w, httptest.NewRequest("PUT", "/", bytes.NewReader(b)))
	if w.Code != want {
		t.Fatal(w.Code, w.Body)
	}
}
func TestWindowsPublish(t *testing.T) {
	cfg := testConfig(t, "http://a", "http://b", time.Second, time.Second)
	cfg.StallTimeout = config.Duration(time.Second)
	path := filepath.Join(t.TempDir(), "policy")
	e := newTestEngine(t, cfg)
	if err := e.LoadWindows(path); err != nil {
		t.Fatal(err)
	}
	v := windowRevision{Policy: windowPolicy{60, 10, 30, 180, 1800, 60, 10000, 60, []windowOverride{{0, 0, "a", "", 35, 150}, {0, 0, "a", "m", 45, 0}}}}
	putWindows(t, e, v, 200)
	putWindows(t, e, v, 409)
	v.Revision = 1
	v.Policy.Order = 1801
	putWindows(t, e, v, 400)
	v.Policy.Order = 1800
	v.Policy.Overrides[1].Model = "other"
	putWindows(t, e, v, 400)
	v.Policy.Overrides[1].Model = ""
	putWindows(t, e, v, 400)
	other := newTestEngine(t, cfg)
	if err := other.LoadWindows(path); err != nil {
		t.Fatal(err)
	}
	for _, eng := range []*Engine{e, other} {
		p := eng.windows.current.Load()
		if p.Revision != 1 || p.Policy.Order != 1800 || p.budget("a", "m", true, 15000) != 46500*time.Millisecond || p.budget("b", "m", true, 800000) != 90*time.Second || p.budget("a", "m", false, 800000) != 150*time.Second {
			t.Fatal(p)
		}
	}
	e.windows.path = filepath.Join(path, "bad")
	putWindows(t, e, *other.windows.current.Load(), 500)
	if e.windows.current.Load().Revision != 1 {
		t.Fatal("published before persistence")
	}
}
func TestWindowsMidRequest(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var n atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-release
		http.Error(w, "bad", 503)
	}))
	defer a.Close()
	b := sseUpstream(t, &n, "ok")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
	cfg.SingleAttempt = true
	cfg.StallTimeout = config.Duration(time.Second)
	e := newTestEngine(t, cfg)
	if err := e.LoadWindows(filepath.Join(t.TempDir(), "policy")); err != nil {
		t.Fatal(err)
	}
	v := windowRevision{Policy: windowPolicy{60, 10, 3, 3, 4, 2, 10000, 0, []windowOverride{}}}
	putWindows(t, e, v, 200)
	done := make(chan int, 1)
	go func() { done <- doRequest(t, e, true).Code }()
	<-entered
	v.Revision = 1
	v.Policy = windowPolicy{60, 10, 1, 1, 1, 1, 10000, 0, []windowOverride{}}
	putWindows(t, e, v, 200)
	time.Sleep(1100 * time.Millisecond)
	close(release)
	if <-done != 200 || n.Load() != 1 {
		t.Fatal("new deadline applied to inflight")
	}
}

func TestWindowsRecoveryRollback(t *testing.T) {
	cfg := testConfig(t, "http://a", "http://b", time.Second, time.Second)
	path := filepath.Join(t.TempDir(), "windows.json")
	load := func() *Engine {
		t.Helper()
		e := newTestEngine(t, cfg)
		if err := e.LoadWindows(path); err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := load()
	if v := e.windows.current.Load(); v.Revision != 0 || v.Policy.OutputStallSeconds != 60 || v.Policy.SecondGapSeconds != 10 {
		t.Fatal(v)
	}
	v := windowRevision{Policy: windowPolicy{
		Base: 30, Nonstream: 60, Order: 180, Stall: 55, TokensPerSecond: 10000, MaxExtra: 20,
		OutputStallSeconds: 50, SecondGapSeconds: 8,
		Overrides: []windowOverride{{Channel: "a", OutputStallSeconds: 45}, {Channel: "a", Model: "m", SecondGapSeconds: 7}},
	}}
	putWindows(t, e, v, 200)
	if stall, gap := e.windows.current.Load().outputWindows("a", "m"); stall != 45*time.Second || gap != 7*time.Second {
		t.Fatal(stall, gap)
	}
	v.Revision, v.Policy.Base = 1, 40
	putWindows(t, e, v, 200)
	check := func(e *Engine, revision int64, base int) {
		t.Helper()
		for _, suffix := range []string{"", ".bak", ".prev"} {
			got := e.readWindowFile(path + suffix)
			want := revision
			if suffix == ".prev" {
				want--
			}
			if got == nil || got.Revision != want || (suffix != ".prev" && got.Policy.Base != base) {
				t.Fatalf("%q: %+v", suffix, got)
			}
		}
	}
	check(e, 2, 40)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	e = load()
	check(e, 2, 40)
	if e.windows.source != "backup" || e.windows.warning == "" {
		t.Fatal("missing cold-start recovery warning")
	}
	before := e.windows.current.Load()
	for _, suffix := range []string{"", ".bak", ".prev"} {
		if err := os.WriteFile(path+suffix, []byte("{"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	e.CheckWindows()
	check(e, 2, 40)
	if e.windows.current.Load() != before || e.windows.source != "memory" {
		t.Fatal("live recovery replaced memory")
	}
	for _, status := range []int{200, 409} {
		w := httptest.NewRecorder()
		e.AdminWindows(w, httptest.NewRequest("PUT", "/", bytes.NewBufferString(`{"revision":2,"rollback":true}`)))
		if w.Code != status {
			t.Fatal(w.Code, w.Body)
		}
	}
	check(load(), 3, 30)
}
