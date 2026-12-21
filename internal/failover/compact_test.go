package failover

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const compactOK = `{"type":"compaction","encrypted_content":"opaque+/=="}`

func TestCompactDelivery(t *testing.T) {
	for _, mode := range []string{"terminal", "item", "json", "rescue"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				i := calls.Add(1)
				out := compactOK
				if mode == "rescue" && i == 1 {
					out = `{"type":"compaction","encrypted_content":" "}`
				}
				if mode != "json" {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				if mode == "item" {
					fmt.Fprintf(w, "event: response.output_item.done\ndata: {\"type\":\"response.output_item.done\",\"item\":%s}\n\n", out)
					out = ""
				}
				body := fmt.Sprintf(`{"status":"completed","model":"m-up","output":[%s],"usage":{"input_tokens":132908,"output_tokens":953}}`, out)
				if mode == "json" {
					fmt.Fprint(w, body)
				} else {
					fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":%s}\n\n", body)
				}
			}))
			defer srv.Close()
			cfg := testConfig(t, srv.URL+"/v1", srv.URL+"/v1", time.Second, time.Second)
			cfg.MasterKey = "tenant"
			eng := newTestEngine(t, cfg)
			r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":"m","input":"hi","stream":%t}`, mode != "json")))
			r.Header.Set("Authorization", "Bearer tenant")
			w := httptest.NewRecorder()
			eng.ServeHTTP(w, r)
			want := int32(1)
			if mode == "rescue" {
				want = 2
			}
			s := w.Body.String()
			if w.Code != 200 || calls.Load() != want || strings.Count(s, "opaque+/==") != 1 || !strings.Contains(s, `"output_tokens":953`) || !strings.Contains(s, `"model":"m"`) {
				t.Fatalf("%d %d %s", w.Code, calls.Load(), s)
			}
		})
	}
}
func TestCompactGuards(t *testing.T) {
	for _, it := range []string{`{"type":"compaction"}`, `{"type":"compaction","encrypted_content":" "}`, `{"type":"reasoning","encrypted_content":"abc"}`, `{"type":"compaction","encrypted_content":true}`, `{"type":"compaction","encrypted_content":"x","status":"failed"}`} {
		n := nativeAdapter{path: "/responses"}
		if n.effectiveBody([]byte(`{"status":"completed","output":[` + it + `]}`)) {
			t.Fatal(it)
		}
	}
	for _, kind := range []string{"response.output_item.added", "response.output_item.done"} {
		n := nativeAdapter{path: "/responses"}
		res, _ := n.feed([]byte(`data: {"type":"` + kind + `","item":` + compactOK + `}`))
		if res != SniffActivity {
			t.Fatal("early commit")
		}
		for _, line := range []string{`{"type":"response.incomplete","response":{"output":[` + compactOK + `]}}`, `{"type":"response.completed","response":{"status":"failed"}}`, `{"type":"response.completed","response":{"error":{"code":"bad"}}}`, `{"type":"response.failed"}`} {
			res, _ = n.feed([]byte("data: " + line))
			if res != SniffTerminal && res != SniffFailed {
				t.Fatal(line)
			}
		}
	}
}
