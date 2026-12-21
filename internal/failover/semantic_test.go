package failover

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemanticLeadWinningAttempt(t *testing.T) {
	for _, retry := range []bool{false, true} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			i := calls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("X-Failover-Semantic-Lead-Ms", "99000")
			fmt.Fprint(w, ": ping\n\ndata: {\"type\":\"response.created\"}\n\n")
			if i == 1 {
				fmt.Fprint(w, "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\",\"id\":\"early\"}}\n\n")
				w.(http.Flusher).Flush()
				time.Sleep(40 * time.Millisecond)
				if retry {
					fmt.Fprint(w, "data: {\"type\":\"response.failed\"}\n\n")
					return
				}
			}
			fmt.Fprint(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}]}}\n\n")
		}))
		defer srv.Close()
		cfg := testConfig(t, srv.URL+"/v1", srv.URL+"/v1", time.Second, time.Second)
		cfg.MasterKey = "tenant"
		r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"m","input":"hi","stream":true}`))
		r.Header.Set("Authorization", "Bearer tenant")
		w := httptest.NewRecorder()
		newTestEngine(t, cfg).ServeHTTP(w, r)
		lead := w.Result().Header.Get("X-Failover-Semantic-Lead-Ms")
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"delta":"ok"`) {
			t.Fatal(w.Code, w.Body.String())
		}
		if retry {
			if lead != "" || calls.Load() != 2 || strings.Contains(w.Body.String(), "early") {
				t.Fatal(lead, calls.Load(), w.Body.String())
			}
		} else if v, err := strconv.Atoi(lead); err != nil || v < 20 || v >= 99000 {
			t.Fatal(lead)
		}
	}
}
