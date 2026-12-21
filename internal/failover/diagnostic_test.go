package failover

import (
	"fmt"
	"github.com/Syuam/failover-gw/internal/quality"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestStreamDiagnosis(t *testing.T) {
	for raw, want := range map[string]string{`data: {"type":"response.failed","response":{"error":{"code":"context_length_exceeded","message":"secret"}}}`: "context_limit", `data: {"type":"error","error":{"type":"rate_limit_error"}}`: "rate_limit", `data: {"type":"error","code":"insufficient_quota"}`: "quota", `data: {"type":"response.failed","code":"secret"}`: "stream_failed", `data: {"type":"secret"}`: "stream_protocol"} {
		f := classifyFrame([]byte(raw), "stream_protocol")
		if auditReason(outcomeError, 200, f) != want {
			t.Fatal(f, want)
		}
	}
	m := map[string]bool{"a": true, "b": true, "c": true, "d": true}
	if !exhaustedLongPass("/v1/responses", 380926, 150*time.Second, 4, m) || exhaustedLongPass("/v1/responses", 380926, time.Minute, 4, m) || exhaustedLongPass("/v1/responses", 380926, 150*time.Second, 5, m) || exhaustedLongPass("/v1/messages", 380926, 150*time.Second, 4, m) || exhaustedLongPass("/v1/responses", 70000, 150*time.Second, 4, m) || repeatRisk(streamFault("server_error")) || repeatRisk(streamFault("rate_limit")) || !repeatRisk(streamFault("empty_eof")) {
		t.Fatal("retry scope")
	}
}
func TestLongFaultStillMigrates(t *testing.T) {
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, `data: {"type":"response.failed","response":{"error":{"code":"context_length_exceeded","message":"secret"}}}`)
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, `data: {"type":"response.output_text.delta","delta":"yes"}`)
		fmt.Fprintln(w, `data: {"type":"response.completed"}`)
	}))
	defer b.Close()
	cfg := testConfig(t, a.URL+"/v1", b.URL+"/v1", time.Second, time.Second)
	e := newTestEngine(t, cfg)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"m","stream":true,"input":"test"}`)))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "yes") || strings.Contains(rec.Body.String(), "secret") || rec.Header().Get("X-Failover-Retry") != "" {
		t.Fatal(rec.Code, rec.Body.String())
	}
}
func TestSilentWindowBounds(t *testing.T) {
	for _, c := range []struct {
		status int
		ms     int64
		n      int
		want   bool
	}{{200, 63083, 5, true}, {0, 63083, 5, false}, {503, 63083, 5, false}, {200, 300, 5, false}, {200, 62000, 5, false}, {200, 63083, 4, false}} {
		a := new(auditChain)
		m := map[string]bool{}
		for i := range c.n {
			name := fmt.Sprint(i)
			m[name] = true
			a.rows = append(a.rows, quality.Attempt{Channel: name, Reason: "empty_terminal", Status: 200})
		}
		a.rows = append(a.rows, quality.Attempt{Channel: "silent", Status: c.status, MS: c.ms, WindowMS: 63105, Reason: "timeout"})
		if a.withSingleSilentWindow(m, c.n+1)["silent"] != c.want {
			t.Fatal(c)
		}
	}
}
