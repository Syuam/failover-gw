package failover

import (
	"fmt"
	"github.com/Syuam/failover-gw/internal/config"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestInterruptedNotDelivered(t *testing.T) {
	for _, tail := range []string{"", "data: {\"error\":{\"message\":\"private\"}}\n\n"} {
		var n atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n.Add(1)
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"visible\"}}]}\n\n"+tail)
		}))
		defer s.Close()
		cfg := testConfig(t, s.URL, s.URL, time.Second, time.Second)
		cfg.CooldownBase = config.Duration(time.Minute)
		cfg.CooldownMax = cfg.CooldownBase
		e := newTestEngine(t, cfg)
		cfg.ExposeUpstream = false
		w := doRequest(t, e, true)
		if n.Load() != 1 || !strings.Contains(w.Body.String(), "visible") || strings.Contains(w.Body.String(), "private") || w.Header().Get("X-Failover-Upstream") != "" {
			t.Fatal(n.Load(), w.Header(), w.Body)
		}
		if len(e.plan(cfg.Models["m"], 0, time.Now(), "", "m")) != 2 {
			t.Fatal("single interruption tripped breaker")
		}
		for i := 1; i < 5; i++ {
			doRequest(t, e, true)
		}
		if p := e.plan(cfg.Models["m"], 0, time.Now(), "", "m"); len(p) != 1 || p[0].up.Name != "b" {
			t.Fatal("failed stream not cooling")
		}
		other := []config.Target{{Upstream: "a", Model: "other"}, {Upstream: "b", Model: "other"}}
		if len(e.plan(other, 0, time.Now(), "", "other")) != 2 {
			t.Fatal("other model also cooled")
		}
	}
}
func TestUnsupportedRouteNoDial(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream call") }))
	defer s.Close()
	cfg := testConfig(t, s.URL, s.URL, time.Second, time.Second)
	for i := range cfg.Upstreams {
		cfg.Upstreams[i].Kind = "anthropic"
	}
	e := newTestEngine(t, cfg)
	for _, path := range []string{"responses", "chat/completions"} {
		w := httptest.NewRecorder()
		e.ServeHTTP(w, httptest.NewRequest("POST", "/v1/"+path, strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"response_format":{"type":"json_object"}}`)))
		if w.Code != 400 {
			t.Fatal(w.Code, w.Body)
		}
	}
}
func TestFragmentedNativeReplay(t *testing.T) {
	item := `{"role":"user","content":"\\\"}],[` + strings.Repeat("x", 125) + `"}`
	messages := `[` + strings.Repeat(item+",", 34000) + item + `]`
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil || !strings.Contains(string(b), messages) || r.ContentLength != int64(len(b)) {
			t.Error("payload changed")
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(500)
			return
		}
		fmt.Fprint(w, `{"content":[{"type":"text","text":"yes"}]}`)
	}))
	defer s.Close()
	cfg := testConfig(t, s.URL, s.URL, 5*time.Second, 5*time.Second)
	e := newTestEngine(t, cfg)
	w := httptest.NewRecorder()
	e.ServeHTTP(w, httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"m","messages":`+messages+`}`)))
	if w.Code != 200 || calls.Load() != 2 {
		t.Fatal(w.Code, w.Body)
	}
}
func TestSingleRouteWindow(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(70 * time.Millisecond)
		fmt.Fprint(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer s.Close()
	cfg := testConfig(t, s.URL, s.URL, time.Second, 10*time.Millisecond)
	cfg.Models["m"] = cfg.Models["m"][:1]
	cfg.SingleNonStreamWindow = config.Duration(time.Second)
	e := newTestEngine(t, cfg)
	if w := doRequest(t, e, false); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
}

func TestFragmentedChatSwitch(t *testing.T) {
	item := `{"role":"user","content":"\\\"}],[` + strings.Repeat("x", 125) + `"}`
	messages := `[` + strings.Repeat(item+",", 34000) + item + `]`
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if !strings.Contains(string(b), "preset") || err != nil || !strings.Contains(string(b), messages[1:]) || r.ContentLength != int64(len(b)) {
			t.Error("payload changed")
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(500)
			return
		}
		fmt.Fprint(w, `{"content":[{"type":"text","text":"yes"}]}`)
	}))
	defer s.Close()
	cfg := testConfig(t, s.URL, s.URL, 5*time.Second, 5*time.Second)
	cfg.Upstreams[1].Kind = "anthropic"
	cfg.SingleAttempt = true
	e := newTestEngine(t, cfg)
	w := httptest.NewRecorder()
	e.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"system","content":"preset"},`+messages[1:]+`}`)))
	if w.Code != 200 || calls.Load() != 2 {
		t.Fatal(w.Code, w.Body)
	}
}

func TestScopedEvidence(t *testing.T) {
	cfg := testConfig(t, "http://a", "http://b", time.Second, time.Second)
	cfg.PriorityWeight = 2
	cfg.Models["m"][1].Priority = 10
	e := newTestEngine(t, cfg)
	m := cfg.Models["m"]
	for i := 0; i < 8; i++ {
		e.stats.Observe(e.breakerKey(m[0]), false, 0)
		e.stats.Observe("a", false, 0)
	}
	if e.plan(m, 0, time.Now())[0].up.Name != "b" {
		t.Fatal("missing evidence")
	}
	other := append([]config.Target(nil), m...)
	other[0].Model = "other"
	other[1].Model = "other"
	if e.plan(other, 0, time.Now())[0].up.Name != "a" {
		t.Fatal("cross-model evidence")
	}
}
func TestBudgetSwitch(t *testing.T) {
	var na, nb atomic.Int32
	a := stallUpstream(t, &na)
	defer a.Close()
	b := sseUpstream(t, &nb, "yes")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, 350*time.Millisecond, 2*time.Second)
	cfg.StreamBudget = config.Duration(500 * time.Millisecond) // legacy value must not halve the hop
	cfg.SingleAttempt = true
	e := newTestEngine(t, cfg)
	start := time.Now()
	w := doRequest(t, e, true)
	if w.Code != 200 || na.Load() != 1 || nb.Load() != 1 || time.Since(start) < 340*time.Millisecond || time.Since(start) > time.Second {
		t.Fatal(w.Code, na.Load(), nb.Load(), time.Since(start))
	}
}
func TestMixedProtocol(t *testing.T) {
	var n atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			fmt.Fprint(w, `data: {"type":"response.output_text.delta","delta":"wrong"}

`)
			return
		}
		fmt.Fprint(w, `data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"right"}}

data: {"type":"message_stop"}

`)
	}))
	defer s.Close()
	cfg := testConfig(t, s.URL, s.URL, time.Second, time.Second)
	cfg.Upstreams[0].Kind = "anthropic"
	cfg.Upstreams[1].MessageModels = []string{"m-up"}
	e := newTestEngine(t, cfg)
	w := httptest.NewRecorder()
	e.ServeHTTP(w, httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"ok"}]}`)))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "right") || strings.Contains(w.Body.String(), "wrong") {
		t.Fatal(w.Code, w.Body)
	}
}
