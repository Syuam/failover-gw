package failover

import (
	"bufio"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/quality"
)

func TestProgressHeartbeatCannotReplay(t *testing.T) {
	var aCalls, bCalls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n")
		w.(http.Flusher).Flush()
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		until := time.After(3 * time.Second)
		for {
			select {
			case <-tick.C:
				io.WriteString(w, ": ping\n\ndata: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0}]}}]}\n\n")
				w.(http.Flusher).Flush()
			case <-r.Context().Done():
				return
			case <-until:
				return
			}
		}
	}))
	defer a.Close()
	b := sseUpstream(t, &bCalls, "from-b")
	defer b.Close()
	cfg := watchdogConfig(t, a.URL, b.URL, 400*time.Millisecond)
	cfg.OutputStallSeconds = 1
	e := newTestEngine(t, cfg)
	srv := httptest.NewServer(e)
	defer srv.Close()
	start := time.Now()
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	rd := bufio.NewReader(resp.Body)
	line, err := rd.ReadString('\n')
	if err != nil || !strings.Contains(line, "first") || time.Since(start) > 800*time.Millisecond {
		t.Fatalf("first output buffered: %s %v", line, err)
	}
	tail, err := io.ReadAll(rd)
	elapsed := time.Since(start)
	if err != nil || elapsed < 900*time.Millisecond || elapsed > 2400*time.Millisecond || !strings.Contains(string(tail), "error") || aCalls.Load() != 1 || bCalls.Load() != 0 {
		t.Fatalf("duration %v, calls %d/%d, err %v body %s", elapsed, aCalls.Load(), bCalls.Load(), err, tail)
	}
}

func TestProgressMeasurements(t *testing.T) {
	var p outputProgress
	start := time.Now().Add(-20 * time.Second)
	p.advance(start)
	p.advance(start.Add(3 * time.Second))
	p.advance(start.Add(12 * time.Second))
	var a quality.Attempt
	p.record(&a, outcomeDelivered, 10*time.Second)
	if a.OutputCount != 3 || a.SecondMS != 3000 || a.MaxGapMS != 9000 || a.Interrupted || a.SecondLimitSec != 10 {
		t.Fatalf("%+v", a)
	}
	p = outputProgress{}
	p.advance(start)
	p.record(&a, outcomeInterrupted, 10*time.Second)
	if a.SecondMS != 0 || a.MaxGapMS < 20000 || !a.Interrupted {
		t.Fatalf("%+v", a)
	}
}

func TestNativeProgress(t *testing.T) {
	for _, tc := range []struct {
		path, line string
		want       SniffResult
	}{
		{"/messages", `{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"x"}}`, SniffEffective},
		{"/messages", `{"type":"content_block_delta","delta":{"type":"input_json_delta","partial_json":""}}`, SniffActivity},
		{"/messages", `{"type":"content_block_delta","delta":{"type":"input_json_delta","partial_json":"a"}}`, SniffEffective},
		{"/responses", `{"type":"response.reasoning_summary_text.delta","delta":"a"}`, SniffEffective},
		{"/responses", `{"type":"response.output_item.done","item":{"type":"message","content":[{"text":"already streamed"}]}}`, SniffActivity},
	} {
		n := nativeAdapter{path: tc.path, emitted: true}
		got, _ := n.feed([]byte("data: " + tc.line + "\n"))
		if got != tc.want {
			t.Errorf("%s: %v", tc.line, got)
		}
	}
}
