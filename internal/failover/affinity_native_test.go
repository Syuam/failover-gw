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

func TestAffinityNativeMigration(t *testing.T) {
	for _, path := range []string{"/v1/responses", "/v1/messages"} {
		t.Run(path, func(t *testing.T) {
			var fail atomic.Int32
			upstream := func(id int32) *httptest.Server {
				return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if fail.Load() == id {
						w.WriteHeader(503)
						return
					}
					if path == "/v1/messages" {
						fmt.Fprint(w, `{"model":"m-up","content":[{"type":"text","text":"yes"}]}`)
					} else {
						fmt.Fprint(w, `{"model":"m-up","output":[{"type":"message","content":[{"type":"output_text","text":"yes"}]}]}`)
					}
				}))
			}
			a, b := upstream(1), upstream(2)
			defer a.Close()
			defer b.Close()
			cfg := testConfig(t, a.URL+"/v1", b.URL+"/v1", time.Second, time.Second)
			cfg.StickyTTL = config.Duration(30 * time.Minute)
			cfg.StickyMargin = .05
			cfg.PriorityWeight = 0
			key := "input"
			if path == "/v1/messages" {
				key = "messages"
				cfg.Upstreams[0].Kind = "anthropic"
				cfg.Upstreams[1].Kind = "anthropic"
			}
			e := newTestEngine(t, cfg)
			for i, id := range []int32{0, 1, 0, 2} {
				fail.Store(id)
				body := fmt.Sprintf(`{"model":"m","%s":[{"role":"user","content":"initial"},{"role":"assistant","content":"reply"},{"role":"user","content":"turn %d"}]}`, key, i)
				rec := httptest.NewRecorder()
				e.ServeHTTP(rec, httptest.NewRequest("POST", path, strings.NewReader(body)))
				got := rec.Header().Get("X-Failover-Upstream")
				t.Log(i, got, rec.Code, e.sticky.control.hits.Load())
				if rec.Code != 200 || got != []string{"a", "b", "b", "a"}[i] {
					t.Fatal(rec.Body.String())
				}
			}
			if e.sticky.control.hits.Load() != 3 || len(e.AdminSticky()) != 1 {
				t.Fatal("unexpected routing")
			}
		})
	}
}
