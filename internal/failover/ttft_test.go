package failover

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
)

func TestTTFTExcludesFailedHopAndStreamTail(t *testing.T) {
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(500)
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(60 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(250 * time.Millisecond)
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer second.Close()
	cfg := testConfig(t, first.URL, second.URL, time.Second, time.Second)
	cfg.StallTimeout = config.Duration(time.Second)
	cfg.SingleAttempt = true
	e := newTestEngine(t, cfg)
	start := time.Now()
	resp := doRequest(t, e, true)
	if resp.Code != 200 || time.Since(start) < 500*time.Millisecond {
		t.Fatalf("expected a full two-hop stream, got %d %s", resp.Code, resp.Body)
	}
	for _, key := range []string{"b", e.breakerKey(cfg.Models["m"][1])} {
		_, ttft := e.stats.scoreAt(key, time.Now())
		if ttft < .05 || ttft >= .24 {
			t.Errorf("%s: expected only the delay to first content, got %.4fs", key, ttft)
		}
	}
}
