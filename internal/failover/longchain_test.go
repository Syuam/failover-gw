package failover

import (
	"fmt"
	"github.com/Syuam/failover-gw/internal/config"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestElapsedExhaustion(t *testing.T) {
	if os.Getenv("LONG_CHAIN_CHECK") != "1" {
		t.Skip("two minute wall clock test")
	}
	var count atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := count.Add(1)
		w.Header().Set("X-Failover-Retry", "exhausted")
		if n > 6 {
			w.WriteHeader(503)
			return
		}
		<-time.After(20100 * time.Millisecond)
		if n%2 == 0 {
			fmt.Fprintln(w, `data: {"type":"response.failed","response":{"error":{"code":"context_length_exceeded","message":"secret"}}}`)
		} else {
			fmt.Fprintln(w, `data: {"type":"response.created"}`)
		}
	}))
	defer s.Close()
	cfg := testConfig(t, s.URL, s.URL, 40*time.Second, time.Second)
	cfg.OrderTimeout = config.Duration(180 * time.Second)
	cfg.SingleAttempt = true
	for _, name := range []string{"c", "d", "e", "f"} {
		u := cfg.Upstreams[0]
		u.Name = name
		cfg.Upstreams = append(cfg.Upstreams, u)
		tr := cfg.Models["m"][0]
		tr.Upstream = name
		cfg.Models["m"] = append(cfg.Models["m"], tr)
	}
	for i, want := range []string{"exhausted", ""} {
		e := newTestEngine(t, cfg)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"m","stream":true,"input":"`+strings.Repeat("abcd ", 380926)+`"}`)))
		t.Log(rec.Code, count.Load(), rec.Header())
		if rec.Code != 502 || count.Load() != int32(6*(i+1)) || strings.Contains(rec.Body.String(), "secret") || rec.Header().Get("X-Failover-Retry") != want {
			t.Fatal(rec.Body.String())
		}
	}
}
