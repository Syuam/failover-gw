package failover

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/metrics"
)

func testConfig(t *testing.T, a, b string, streamWindow, nonStreamWindow time.Duration) *config.Config {
	t.Helper()
	return &config.Config{
		Window:          config.Duration(streamWindow),
		NonStreamWindow: config.Duration(nonStreamWindow),
		OrderTimeout:    config.Duration(10 * time.Second),
		CooldownBase:    config.Duration(50 * time.Millisecond),
		CooldownMax:     config.Duration(100 * time.Millisecond),
		Upstreams: []config.Upstream{
			{Name: "a", Kind: "openai", BaseURL: a, APIKey: "ka"},
			{Name: "b", Kind: "openai", BaseURL: b, APIKey: "kb"},
		},
		Models: map[string][]config.Target{
			"m": {
				{Upstream: "a", Model: "m-up", Priority: 10},
				{Upstream: "b", Model: "m-up", Priority: 5},
			},
		},
	}
}

func newTestEngine(t *testing.T, cfg *config.Config) *Engine {
	t.Helper()
	cfg.ExposeUpstream = true
	client := &http.Client{Transport: &http.Transport{}}
	return NewEngine(cfg, client, NewHealth(cfg.CooldownBase.D(), cfg.CooldownMax.D(), 10*time.Second), metrics.New(), nil)
}

func doRequest(t *testing.T, eng *Engine, stream bool) *httptest.ResponseRecorder {
	t.Helper()
	body := `{"model":"m","stream":` + boolString(stream) + `,"messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	eng.ServeHTTP(rec, req)
	return rec
}

func boolString(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

// stallUpstream accepts the request and never sends a byte until the client
// gives up, which is exactly the failure mode the pre-output window exists for.
func stallUpstream(t *testing.T, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
}

func sseUpstream(t *testing.T, calls *atomic.Int32, content string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		frame, _ := json.Marshal(map[string]any{
			"choices": []any{map[string]any{"delta": map[string]any{"content": content}}},
		})
		io.WriteString(w, "data: "+string(frame)+"\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
}

func TestFailoverWhenFirstHopStalls(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := stallUpstream(t, &aCalls)
	defer a.Close()
	b := sseUpstream(t, &bCalls, "hello")
	defer b.Close()

	eng := newTestEngine(t, testConfig(t, a.URL, b.URL, 120*time.Millisecond, 2*time.Second))
	rec := doRequest(t, eng, true)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := strings.Count(rec.Body.String(), "hello"); got != 1 {
		t.Fatalf("body = %q, want exactly one hello", rec.Body.String())
	}
	if aCalls.Load() != 1 || bCalls.Load() != 1 {
		t.Fatalf("calls a=%d b=%d, want 1/1", aCalls.Load(), bCalls.Load())
	}
}

func TestFailoverOnEmptyStream(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer a.Close()
	b := sseUpstream(t, &bCalls, "second")
	defer b.Close()

	eng := newTestEngine(t, testConfig(t, a.URL, b.URL, 2*time.Second, 2*time.Second))
	rec := doRequest(t, eng, true)

	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "second") {
		t.Fatalf("status = %d, body = %q", rec.Code, rec.Body.String())
	}
	if bCalls.Load() != 1 {
		t.Fatalf("second upstream calls = %d, want 1", bCalls.Load())
	}
}

func TestNoReplayAfterContent(t *testing.T) {
	var bCalls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"choices":[{"delta":{"content":"AAA"}}]}`+"\n\n")
		// No [DONE]: the stream broke after content reached the client.
	}))
	defer a.Close()
	b := sseUpstream(t, &bCalls, "BBB")
	defer b.Close()

	eng := newTestEngine(t, testConfig(t, a.URL, b.URL, 2*time.Second, 2*time.Second))
	rec := doRequest(t, eng, true)

	if got := rec.Body.String(); !strings.Contains(got, "AAA") || strings.Contains(got, "BBB") {
		t.Fatalf("body = %q, want only the first hop's content", got)
	}
	if bCalls.Load() != 0 {
		t.Fatalf("second upstream was replayed %d times after delivery", bCalls.Load())
	}
}

func TestNonStreamEmptyFailsOver(t *testing.T) {
	var bCalls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":""}}]}`)
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer b.Close()

	eng := newTestEngine(t, testConfig(t, a.URL, b.URL, 2*time.Second, 2*time.Second))
	rec := doRequest(t, eng, false)

	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"content":"ok"`)) {
		t.Fatalf("status = %d, body = %q", rec.Code, rec.Body.String())
	}
	if bCalls.Load() != 1 {
		t.Fatalf("second upstream calls = %d, want 1", bCalls.Load())
	}
}

func TestClientFaultDoesNotCoolUpstream(t *testing.T) {
	var aCalls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"bad request"}}`)
	}))
	defer a.Close()
	var bCalls atomic.Int32
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()

	eng := newTestEngine(t, testConfig(t, a.URL, b.URL, time.Second, time.Second))
	for i := 0; i < 2; i++ {
		rec := doRequest(t, eng, true)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "from-b") {
			t.Fatalf("request %d: status = %d body = %q", i+1, rec.Code, rec.Body.String())
		}
	}
	if aCalls.Load() != 2 {
		t.Fatalf("400 upstream calls = %d, want 2 (a bad request must not cool it)", aCalls.Load())
	}
}

func TestCredentialFaultCoolsUpstream(t *testing.T) {
	var aCalls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		io.WriteString(w, `{"error":{"message":"bad key"}}`)
	}))
	defer a.Close()
	var bCalls atomic.Int32
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()

	eng := newTestEngine(t, testConfig(t, a.URL, b.URL, time.Second, time.Second))
	for i := 0; i < 6; i++ {
		rec := doRequest(t, eng, true)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: status = %d", i+1, rec.Code)
		}
	}
	if aCalls.Load() != 5 {
		t.Fatalf("401 upstream calls = %d, want 5 (it must be cooling)", aCalls.Load())
	}
	if bCalls.Load() != 6 {
		t.Fatalf("healthy upstream calls = %d, want 6", bCalls.Load())
	}
}

func TestUpstreamHeader(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := stallUpstream(t, &aCalls)
	defer a.Close()
	b := sseUpstream(t, &bCalls, "hello")
	defer b.Close()

	eng := newTestEngine(t, testConfig(t, a.URL, b.URL, 100*time.Millisecond, time.Second))
	rec := doRequest(t, eng, true)
	if got := rec.Header().Get("X-Failover-Upstream"); got != "b" {
		t.Fatalf("X-Failover-Upstream = %q, want b", got)
	}
}

// commitThenStallUpstream emits one effective content frame and then stays
// silent, simulating an upstream that dies mid-stream after commit.
func commitThenStallUpstream(t *testing.T, calls *atomic.Int32, silent time.Duration) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n")
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}\n\n")
		fl.Flush()
		time.Sleep(silent)
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"-late\"},\"finish_reason\":null}]}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
		fl.Flush()
	}))
}

func watchdogConfig(t *testing.T, a, b string, stall time.Duration) *config.Config {
	t.Helper()
	cfg := testConfig(t, a, b, time.Second, time.Second)
	cfg.StallTimeout = config.Duration(stall)
	return cfg
}

func TestPostCommitStallWatchdogCuts(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := commitThenStallUpstream(t, &aCalls, 3*time.Second)
	defer a.Close()
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()

	eng := newTestEngine(t, watchdogConfig(t, a.URL, b.URL, 300*time.Millisecond))
	start := time.Now()
	rec := doRequest(t, eng, true)
	elapsed := time.Since(start)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "partial") {
		t.Fatalf("committed content missing from client stream: %.200s", body)
	}
	// the watchdog must cut long before the upstream's 3s silence ends,
	// so the late frame must never arrive
	if strings.Contains(body, "-late") {
		t.Fatalf("late post-stall content leaked into client stream")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("watchdog did not cut promptly: elapsed %v", elapsed)
	}
	if bCalls.Load() != 0 {
		t.Fatalf("post-commit hop must never be replayed, b calls = %d", bCalls.Load())
	}
}

func TestPostCommitActivityResetsWatchdog(t *testing.T) {
	var aCalls atomic.Int32
	// frames arrive 250ms apart, watchdog at 600ms: each frame resets it,
	// so the full stream must be delivered even though total time exceeds
	// the watchdog several times over.
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		frame := func(delta string) {
			io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\""+delta+"\"},\"finish_reason\":null}]}\n\n")
			fl.Flush()
		}
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n")
		for _, part := range []string{"one", "two", "three", "four"} {
			frame(part)
			time.Sleep(250 * time.Millisecond)
		}
		io.WriteString(w, "data: [DONE]\n\n")
		fl.Flush()
	}))
	defer a.Close()
	var bCalls atomic.Int32
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()

	eng := newTestEngine(t, watchdogConfig(t, a.URL, b.URL, 600*time.Millisecond))
	rec := doRequest(t, eng, true)
	body := rec.Body.String()
	for _, part := range []string{"one", "two", "three", "four"} {
		if !strings.Contains(body, part) {
			t.Fatalf("stream truncated by watchdog despite regular activity, missing %q: %.200s", part, body)
		}
	}
	if !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("stream did not complete: %.200s", body)
	}
}

func TestWindowForResolutionOrder(t *testing.T) {
	cfg := testConfig(t, "http://a", "http://b", 10*time.Second, 20*time.Second)
	cfg.Upstreams[0].Window = config.Duration(7 * time.Second)
	cfg.Models["m"][0].Window = config.Duration(3 * time.Second)
	eng := newTestEngine(t, cfg)

	up := cfg.Upstreams[0]
	// target-level wins over upstream-level
	c := candidate{target: cfg.Models["m"][0], up: up}
	if got := eng.windowFor(c, true, 0); got != 3*time.Second {
		t.Fatalf("target window: got %v want 3s", got)
	}
	// upstream-level wins over global
	c2 := candidate{target: config.Target{Upstream: "a", Model: "x"}, up: up}
	if got := eng.windowFor(c2, true, 0); got != 7*time.Second {
		t.Fatalf("upstream window: got %v want 7s", got)
	}
	// global stream/nonstream fallback
	up2 := cfg.Upstreams[1]
	c3 := candidate{target: config.Target{Upstream: "b", Model: "x"}, up: up2}
	if got := eng.windowFor(c3, true, 0); got != 10*time.Second {
		t.Fatalf("global stream window: got %v want 10s", got)
	}
	if got := eng.windowFor(c3, false, 0); got != 20*time.Second {
		t.Fatalf("global nonstream window: got %v want 20s", got)
	}
}

func TestSlowUpstreamNotKilledWithOverride(t *testing.T) {
	var aCalls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		fl.Flush()
		// first token at 600ms — beyond the 300ms global window, inside the override
		time.Sleep(600 * time.Millisecond)
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"slow-but-alive\"},\"finish_reason\":null}]}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
		fl.Flush()
	}))
	defer a.Close()
	var bCalls atomic.Int32
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()

	cfg := testConfig(t, a.URL, b.URL, 300*time.Millisecond, time.Second)
	// upstream-level override: this provider needs 2s to first token
	cfg.Upstreams[0].Window = config.Duration(2 * time.Second)
	eng := newTestEngine(t, cfg)

	rec := doRequest(t, eng, true)
	if rec.Header().Get("X-Failover-Upstream") != "a" {
		t.Fatalf("slow upstream with calibrated window must not be false-killed; upstream = %q",
			rec.Header().Get("X-Failover-Upstream"))
	}
	if !strings.Contains(rec.Body.String(), "slow-but-alive") {
		t.Fatalf("body missing slow upstream content: %.200s", rec.Body.String())
	}
	if bCalls.Load() != 0 {
		t.Fatalf("no failover should have happened, b calls = %d", bCalls.Load())
	}
}

func TestAdaptiveTieOrdering(t *testing.T) {
	// two upstreams at the SAME priority; a silently dies half the time
	var aCalls, bCalls atomic.Int32
	flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := aCalls.Add(1)
		if n%2 == 1 {
			// odd hits: die silent — no bytes at all
			time.Sleep(1500 * time.Millisecond)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"flaky-ok\"},\"finish_reason\":null}]}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer flaky.Close()
	stable := sseUpstream(t, &bCalls, "stable-ok")
	defer stable.Close()

	cfg := &config.Config{
		Window:          config.Duration(300 * time.Millisecond),
		NonStreamWindow: config.Duration(time.Second),
		OrderTimeout:    config.Duration(10 * time.Second),
		CooldownBase:    config.Duration(50 * time.Millisecond),
		CooldownMax:     config.Duration(100 * time.Millisecond),
		Upstreams: []config.Upstream{
			{Name: "aaa-flaky", Kind: "openai", BaseURL: flaky.URL},
			{Name: "zzz-stable", Kind: "openai", BaseURL: stable.URL},
		},
		Models: map[string][]config.Target{
			"m": {
				{Upstream: "aaa-flaky", Model: "x", Priority: 5},
				{Upstream: "zzz-stable", Model: "x", Priority: 5},
			},
		},
	}
	eng := newTestEngine(t, cfg)

	// drive several requests; initially ties break by name (aaa first),
	// after evidence accumulates zzz-stable must take over tie leadership
	orderFlips := 0
	lastFirst := ""
	for i := 0; i < 8; i++ {
		order := eng.plan(cfg.Targets("m"), 0, time.Now())
		if len(order) > 0 {
			first := order[0].up.Name
			if lastFirst != "" && first != lastFirst {
				orderFlips++
			}
			lastFirst = first
		}
		rec := doRequest(t, eng, true)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d failed: %d", i, rec.Code)
		}
		time.Sleep(120 * time.Millisecond) // let cooldowns lapse so both stay candidates
	}
	finalOrder := eng.plan(cfg.Targets("m"), 0, time.Now())
	if finalOrder[0].up.Name != "zzz-stable" {
		t.Fatalf("measured-reliable upstream should lead the tie, got %q first", finalOrder[0].up.Name)
	}
}

func TestWeightedPriorityOrdering(t *testing.T) {
	// the user's rule: priority is a weighted input, not an absolute order.
	// a=prio10/sr0.3 vs b=prio5/sr0.9, weight 2 → a: 10+0.6=10.6, b: 5+1.8=6.8
	// → a still leads: the tier gap is wider than the reliability math.
	// but with a=prio6 (gap of one) → a: 6.6 < b: 6.8 → b must take the order.
	mkcfg := func(prioA int) *config.Config {
		cfg := testConfig(t, "http://a", "http://b", time.Second, time.Second)
		cfg.PriorityWeight = 2.0
		cfg.Models["m"][0].Priority = prioA // a
		cfg.Models["m"][1].Priority = 5     // b
		return cfg
	}
	seedStats := func(eng *Engine) {
		eng.stats = newUpstreamStats(time.Minute)
		for i := 0; i < 6; i++ {
			eng.stats.Observe(eng.breakerKey(eng.cfg.Models["m"][0]), false, 0) // sr ≈ 0.18
		}
		for i := 0; i < 4; i++ {
			eng.stats.Observe(eng.breakerKey(eng.cfg.Models["m"][1]), true, 0.1) // sr ≈ 0.94
		}
	}

	eng := newTestEngine(t, mkcfg(10))
	seedStats(eng)
	order := eng.plan(eng.cfg.Targets("m"), 0, time.Now())
	if order[0].up.Name != "a" {
		t.Fatalf("wide tier gap must survive a reliability deficit, got %q", order[0].up.Name)
	}

	eng2 := newTestEngine(t, mkcfg(6))
	seedStats(eng2)
	order = eng2.plan(eng2.cfg.Targets("m"), 0, time.Now())
	if order[0].up.Name != "b" {
		t.Fatalf("customer first: reliable backup must overtake a flaky leader one tier up, got %q", order[0].up.Name)
	}

	// weight 0 = strict static priority regardless of evidence
	cfg3 := mkcfg(6)
	cfg3.PriorityWeight = 0
	eng3 := newTestEngine(t, cfg3)
	seedStats(eng3)
	order = eng3.plan(eng3.cfg.Targets("m"), 0, time.Now())
	if order[0].up.Name != "a" {
		t.Fatalf("weight 0 must restore strict static priority, got %q", order[0].up.Name)
	}
}

func TestStickySessionAffinity(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := sseUpstream(t, &aCalls, "from-a")
	defer a.Close()
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()

	cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
	cfg.StickyTTL = config.Duration(5 * time.Minute)
	cfg.StickyMargin = 0.15
	// equal priorities: tie order falls back to name -> "a" wins by default
	cfg.Models["m"][0].Priority = 5
	cfg.Models["m"][1].Priority = 5
	eng := newTestEngine(t, cfg)

	// conversation with stable opening: first request lands on "a" (name order)
	body1 := `{"model":"m","stream":true,"messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello thread"}]}`
	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body1))
	rec1 := httptest.NewRecorder()
	eng.ServeHTTP(rec1, req1)
	firstUp := rec1.Header().Get("X-Failover-Upstream")

	// give "a" a MILD measured deficit (composite ~0.86 vs 1.0: within the
	// 0.15 margin): without stickiness the tie would flip to b, but the
	// thread must still go home — cache hits are worth a small deficit.
	for i := 0; i < 4; i++ {
		eng.stats.Observe(eng.breakerKey(eng.cfg.Models["m"][0]), false, 0)
	}
	for i := 0; i < 8; i++ {
		eng.stats.Observe(eng.breakerKey(eng.cfg.Models["m"][0]), true, 0.2)
	}
	for i := 0; i < 5; i++ {
		eng.stats.Observe(eng.breakerKey(eng.cfg.Models["m"][1]), true, 0.05)
	}

	body2 := `{"model":"m","stream":true,"messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello thread"},{"role":"assistant","content":"hi"},{"role":"user","content":"follow up"}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body2))
	rec2 := httptest.NewRecorder()
	eng.ServeHTTP(rec2, req2)
	if got := rec2.Header().Get("X-Failover-Upstream"); got != firstUp {
		t.Fatalf("sticky thread must return home: first=%s second=%s", firstUp, got)
	}

	// an UNRELATED conversation gets no affinity and follows measurement
	body3 := `{"model":"m","stream":true,"messages":[{"role":"user","content":"completely different"}]}`
	req3 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body3))
	rec3 := httptest.NewRecorder()
	eng.ServeHTTP(rec3, req3)
	if got := rec3.Header().Get("X-Failover-Upstream"); got != "b" {
		t.Fatalf("unrelated conversation should follow measurement to b, got %s", got)
	}

	// but a BRUTALLY degraded home (composite far beyond margin) loses even
	// its own thread: cache hits are not worth a dying provider
	for i := 0; i < 14; i++ {
		eng.stats.Observe(eng.breakerKey(eng.cfg.Models["m"][0]), false, 0)
	}
	req4 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body2))
	rec4 := httptest.NewRecorder()
	eng.ServeHTTP(rec4, req4)
	if got := rec4.Header().Get("X-Failover-Upstream"); got != "b" {
		t.Fatalf("brutally degraded home must lose its thread, got %s", got)
	}
}

func TestStickyHomeLostWhenCooling(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := sseUpstream(t, &aCalls, "from-a")
	defer a.Close()
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
	cfg.StickyTTL = config.Duration(5 * time.Minute)
	eng := newTestEngine(t, cfg)

	seed := sessionSeed([]byte(`{"messages":[{"role":"user","content":"thread x"}]}`))
	eng.sticky.record(seed, "a", time.Now())
	// a is cooling: sticky must not resurrect it
	tripForTest(t, eng.health, eng.breakerKey(config.Target{Upstream: "a", Model: "m-up"}), time.Now())
	order := eng.plan(cfg.Targets("m"), seed, time.Now())
	if order[0].up.Name != "b" {
		t.Fatalf("cooling home must lose sticky preference, got %q first", order[0].up.Name)
	}
}

func TestBetrayalMigrationIsOneWay(t *testing.T) {
	// the operator's scenario: thread on a, a dies mid-thread, failover to b,
	// a recovers — the thread must NOT move back to a (second cache cost),
	// while NEW conversations freely use a again.
	var aCalls, bCalls atomic.Int32
	var aDown atomic.Bool
	aFlaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		if aDown.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a-ok\"},\"finish_reason\":null}]}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer aFlaky.Close()
	b := sseUpstream(t, &bCalls, "b-ok")
	defer b.Close()

	cfg := testConfig(t, aFlaky.URL, b.URL, time.Second, time.Second)
	cfg.StickyTTL = config.Duration(5 * time.Minute)
	eng := newTestEngine(t, cfg)

	thread := func(followup string) string {
		return `{"model":"m","stream":true,"messages":[{"role":"user","content":"our thread opening"},{"role":"assistant","content":"x"},{"role":"user","content":"` + followup + `"}]}`
	}
	fire := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		rec := httptest.NewRecorder()
		eng.ServeHTTP(rec, req)
		return rec
	}

	// phase 1: a healthy — thread lands on a
	rec := fire(thread("first"))
	if got := rec.Header().Get("X-Failover-Upstream"); got != "a" {
		t.Fatalf("setup: thread should land on a first, got %s", got)
	}
	// phase 2: a goes down mid-thread — failover to b, betrayal mark on a
	aDown.Store(true)
	rec = fire(thread("second"))
	if got := rec.Header().Get("X-Failover-Upstream"); got != "b" {
		t.Fatalf("failover should land on b, got %s", got)
	}
	// phase 3: a recovers — but the migrated thread must stay on b
	aDown.Store(false)
	time.Sleep(120 * time.Millisecond) // let cooldown lapse so a IS a candidate again
	rec = fire(thread("third"))
	if got := rec.Header().Get("X-Failover-Upstream"); got != "b" {
		t.Fatalf("recovered a must not pull the migrated thread back, got %s", got)
	}
	// phase 4: brand-new conversations have no betrayal memory and use a freely
	other := `{"model":"m","stream":true,"messages":[{"role":"user","content":"brand new chat"}]}`
	rec = fire(other)
	if got := rec.Header().Get("X-Failover-Upstream"); got != "a" {
		t.Fatalf("new conversations should use recovered a normally, got %s", got)
	}
}

func TestBetrayalIgnoredWhenNoInnocentLeft(t *testing.T) {
	var aCalls atomic.Int32
	a := sseUpstream(t, &aCalls, "only-a")
	defer a.Close()
	cfg := &config.Config{
		Window:          config.Duration(time.Second),
		NonStreamWindow: config.Duration(time.Second),
		OrderTimeout:    config.Duration(10 * time.Second),
		CooldownBase:    config.Duration(50 * time.Millisecond),
		CooldownMax:     config.Duration(100 * time.Millisecond),
		StickyTTL:       config.Duration(5 * time.Minute),
		Upstreams:       []config.Upstream{{Name: "a", Kind: "openai", BaseURL: a.URL}},
		Models:          map[string][]config.Target{"m": {{Upstream: "a", Model: "x", Priority: 5}}},
	}
	eng := newTestEngine(t, cfg)
	seed := sessionSeed([]byte(`{"messages":[{"role":"user","content":"t"}]}`))
	eng.sticky.betray(seed, "a", time.Now())
	order := eng.plan(cfg.Targets("m"), seed, time.Now())
	if len(order) == 0 || order[0].up.Name != "a" {
		t.Fatalf("betrayal marks must never cause an outage: a must still serve")
	}
}

func TestForgiveOnVoluntaryReturn(t *testing.T) {
	var aCalls atomic.Int32
	a := sseUpstream(t, &aCalls, "a-ok")
	defer a.Close()
	cfg := testConfig(t, a.URL, a.URL, time.Second, time.Second)
	cfg.StickyTTL = config.Duration(5 * time.Minute)
	eng := newTestEngine(t, cfg)
	seed := uint64(42)
	eng.sticky.betray(seed, "a", time.Now())
	if !eng.sticky.isBetrayed(seed, "a", time.Now()) {
		t.Fatal("betrayal should be recorded")
	}
	eng.sticky.forgive(seed, "a")
	if eng.sticky.isBetrayed(seed, "a", time.Now()) {
		t.Fatal("forgiveness should clear the betrayal")
	}
}

func TestEstimateInputTokens(t *testing.T) {
	small := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	big := []byte(`{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("abcdefgh", 5000) + `"}]}`)
	s := estimateInputTokens(small)
	b := estimateInputTokens(big)
	if s < 1 || s > 50 {
		t.Fatalf("small estimate off: %d", s)
	}
	// 40000 chars / 4 ≈ 10000 tokens
	if b < 8000 || b > 12000 {
		t.Fatalf("big estimate off: %d", b)
	}
}

func TestWindowScalesWithInputSize(t *testing.T) {
	cfg := testConfig(t, "http://a", "http://b", 10*time.Second, 20*time.Second)
	cfg.WindowPer1K = config.Duration(2 * time.Second)
	cfg.WindowMaxExtra = config.Duration(60 * time.Second)
	eng := newTestEngine(t, cfg)
	up := cfg.Upstreams[1] // no overrides
	c := candidate{target: config.Target{Upstream: "b", Model: "x"}, up: up}

	if got := eng.windowFor(c, true, 0); got != 10*time.Second {
		t.Fatalf("tiny request keeps base window: got %v", got)
	}
	// 10k tokens → +20s
	if got := eng.windowFor(c, true, 10000); got != 30*time.Second {
		t.Fatalf("10k tokens should add 20s: got %v", got)
	}
	// 100k tokens → capped at base+60s
	if got := eng.windowFor(c, true, 100000); got != 70*time.Second {
		t.Fatalf("cap must bind: got %v want 70s", got)
	}
	// override replaces the base but keeps scaling
	cfg.Upstreams[0].Window = config.Duration(5 * time.Second)
	c2 := candidate{target: config.Target{Upstream: "a", Model: "x"}, up: cfg.Upstreams[0]}
	if got := eng.windowFor(c2, true, 10000); got != 25*time.Second {
		t.Fatalf("override base 5s + 20s scale: got %v", got)
	}
}

func TestLargeRequestSurvivesSlowUpstream(t *testing.T) {
	// end-to-end: upstream answers at 1.0s. window base 300ms → small request
	// would fail over, but a large request earns a scaled budget and stays.
	var aCalls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		fl.Flush()
		time.Sleep(time.Second)
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"big-ctx-ok\"},\"finish_reason\":null}]}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
		fl.Flush()
	}))
	defer a.Close()
	var bCalls atomic.Int32
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()

	cfg := testConfig(t, a.URL, b.URL, 300*time.Millisecond, time.Second)
	cfg.WindowPer1K = config.Duration(500 * time.Millisecond) // 1k tokens → +0.5s
	cfg.WindowMaxExtra = config.Duration(5 * time.Second)
	eng := newTestEngine(t, cfg)

	// ~8k chars ≈ 2k tokens → window ≈ 300ms + 1s > upstream's 1s answer time
	bigContent := strings.Repeat("abcdefgh", 1000)
	body := `{"model":"m","stream":true,"messages":[{"role":"user","content":"` + bigContent + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	eng.ServeHTTP(rec, req)
	if rec.Header().Get("X-Failover-Upstream") != "a" {
		t.Fatalf("large request must earn a scaled window and stay on a, got %q",
			rec.Header().Get("X-Failover-Upstream"))
	}
	if !strings.Contains(rec.Body.String(), "big-ctx-ok") {
		t.Fatalf("content missing: %.150s", rec.Body.String())
	}

	// same upstream, tiny request → 300ms base window, must fail over
	body2 := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body2))
	rec2 := httptest.NewRecorder()
	eng.ServeHTTP(rec2, req2)
	if rec2.Header().Get("X-Failover-Upstream") != "b" {
		t.Fatalf("tiny request must keep the small window and fail over, got %q",
			rec2.Header().Get("X-Failover-Upstream"))
	}
}

func TestKeyScopedPoolBoundary(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := sseUpstream(t, &aCalls, "from-a")
	defer a.Close()
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
	cfg.MasterKey = "master"
	eng := newTestEngine(t, cfg)

	// create a tenant key bound to upstream b only
	k, err := eng.keys.Create("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	eng.keys.Update(k.ID, func(kk *APIKey) { kk.Bindings = []string{"b"} })

	fire := func(key, content string) *httptest.ResponseRecorder {
		body := `{"model":"m","stream":true,"messages":[{"role":"user","content":"` + content + `"}]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		rec := httptest.NewRecorder()
		eng.ServeHTTP(rec, req)
		return rec
	}

	// tenant key on healthy pool: lands on b (its only allowed upstream)
	rec := fire(k.ID, "t1")
	if got := rec.Header().Get("X-Failover-Upstream"); got != "b" {
		t.Fatalf("bound key must use b, got %q", got)
	}
	// master key: whole pool, uses a (higher priority)
	rec = fire("master", "t2")
	if got := rec.Header().Get("X-Failover-Upstream"); got != "a" {
		t.Fatalf("master should use a, got %q", got)
	}
	// unknown key: rejected
	rec = fire("fgw-nonexistent", "t3")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unknown key must be 401, got %d", rec.Code)
	}
	// disabled key: rejected
	eng.keys.Update(k.ID, func(kk *APIKey) { kk.Disabled = true })
	rec = fire(k.ID, "t4")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("disabled key must be 401, got %d", rec.Code)
	}
}

func TestPerKeySuccessRateRouting(t *testing.T) {
	cfg := testConfig(t, "http://a", "http://b", time.Second, time.Second)
	cfg.PriorityWeight = 2.0
	eng := newTestEngine(t, cfg)
	// a chronically fails for THIS key only: global evidence stays clean
	eng.stats.Observe(eng.breakerKey(eng.cfg.Models["m"][0]), true, 0.1)
	eng.stats.Observe(eng.breakerKey(eng.cfg.Models["m"][0]), true, 0.1)
	for i := 0; i < 5; i++ {
		eng.routeKeys.Observe("tenant-x", eng.breakerKey(cfg.Models["m"][0]), false, 0)
	}
	// per-key sr for a is terrible; global is fine. Weighted ordering must
	// use the key's own evidence: eff_a(key) = 10+2×~0.3 = 10.6 vs
	// eff_b(key) = 5+2×1 = 7 — hmm, still a leads because of the huge gap.
	// Use equal priorities to make the effect visible:
	cfg.Models["m"][1].Priority = 10
	order := eng.plan(cfg.Targets("m"), 0, time.Now(), "tenant-x")
	if order[0].up.Name != "b" {
		t.Fatalf("per-key evidence must demote a for tenant-x, got %q first", order[0].up.Name)
	}
	// a DIFFERENT key with clean history still prefers a
	order2 := eng.plan(cfg.Targets("m"), 0, time.Now(), "tenant-y")
	if order2[0].up.Name != "a" {
		t.Fatalf("tenant-y inherits global evidence and prefers a, got %q", order2[0].up.Name)
	}
}

func TestKeyModelGateAndPriorityOverride(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := sseUpstream(t, &aCalls, "from-a")
	defer a.Close()
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
	cfg.MasterKey = "master"
	eng := newTestEngine(t, cfg)

	k, _ := eng.keys.Create("tenant-models")
	// key may only use model "m", and inside it b must outrank a (inverted!)
	eng.keys.Update(k.ID, func(kk *APIKey) {
		kk.Models = map[string]KeyModelScope{
			"m": {
				Upstreams:        []string{"a", "b"},
				PriorityOverride: map[string]int{"a": 1, "b": 99},
			},
		}
	})

	fire := func(key, model, content string) *httptest.ResponseRecorder {
		body := `{"model":"` + model + `","stream":true,"messages":[{"role":"user","content":"` + content + `"}]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+key)
		rec := httptest.NewRecorder()
		eng.ServeHTTP(rec, req)
		return rec
	}

	// allowed model: b leads because of the priority override (inverts global a-first)
	rec := fire(k.ID, "m", "hello")
	if rec.Code != http.StatusOK {
		t.Fatalf("allowed model should pass, got %d", rec.Code)
	}
	if got := rec.Header().Get("X-Failover-Upstream"); got != "b" {
		t.Fatalf("priority override must invert the chain for this key, got %q", got)
	}
	// master key on the same model: global chain, a leads
	rec = fire("master", "m", "hello2")
	if got := rec.Header().Get("X-Failover-Upstream"); got != "a" {
		t.Fatalf("master keeps global ordering, got %q", got)
	}
	// forbidden model that EXISTS in config but is not in the key's table: 403
	cfg.Models["other"] = []config.Target{{Upstream: "a", Model: "x", Priority: 1}}
	rec = fire(k.ID, "other", "hello3")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unlisted model must be 403, got %d", rec.Code)
	}
	// sanity: master can still use it
	rec = fire("master", "other", "hello3b")
	if rec.Code != http.StatusOK {
		t.Fatalf("master should use any configured model, got %d", rec.Code)
	}
	// upstream subset restriction: drop a from the scope, a dies -> still b; b dies -> 502 no escape
	eng.keys.Update(k.ID, func(kk *APIKey) {
		kk.Models = map[string]KeyModelScope{"m": {Upstreams: []string{"b"}}}
	})
	rec = fire(k.ID, "m", "hello4")
	if got := rec.Header().Get("X-Failover-Upstream"); got != "b" {
		t.Fatalf("subset scope should use b, got %q", got)
	}
}
