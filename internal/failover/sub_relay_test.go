package failover

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func subReply(t *testing.T, path string, stream bool, body string) *httptest.ResponseRecorder {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
		} else {
			w.Header().Set("Content-Type", "application/json")
		}
		io.WriteString(w, body)
	}))
	defer srv.Close()
	cfg := testConfig(t, srv.URL, srv.URL, time.Second, time.Second)
	cfg.StatusOrRefusedOnly = true
	r := httptest.NewRequest("POST", path, strings.NewReader(fmt.Sprintf(`{"model":"m","input":"hi","messages":[{"role":"user","content":"hi"}],"stream":%t}`, stream)))
	w := httptest.NewRecorder()
	newTestEngine(t, cfg).ServeHTTP(w, r)
	return w
}

func TestSubRelayExactBytes(t *testing.T) {
	wire := "\xef\xbb\xbf: heartbeat\r\nid: 123\r\nretry: 500\r\nevent: sub2api.timing\r\ndata: { \"type\": \"sub2api.timing\", \"ms\": 2 }\r\n\r\n" +
		"event: vendor.error_rate\ndata: {\"type\":\"future.failed_count\",\ndata: \"error\":false, \"model\":\"vendor\", \"usage\":{\"billing_usage\":42}}\n\n" +
		"event: message_start\rdata: not-json\r\r" +
		"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"error failed\",\"tool\":{\"error\":\"example\"}}\n\n" +
		"data: {\"type\":\"response.completed\",\"response\":{\"model\":\"actual\",\"output\":[]}}\n\n: trailing\n\ndata: [DONE]\n\nlast: no newline"
	for _, path := range []string{"/v1/responses", "/v1/messages", "/v1/chat/completions"} {
		for _, stream := range []bool{true, false} {
			body := wire
			if !stream {
				body = ` { "model":"actual", "future":[1,2], "error": null, "usage":{"billing_usage":17},"output":[] } `
			}
			w := subReply(t, path, stream, body)
			if w.Code != 200 || w.Body.String() != body {
				t.Errorf("%s stream=%t: %d %q", path, stream, w.Code, w.Body.String())
			}
		}
	}
}
func TestSubRelayErrors(t *testing.T) {
	for _, body := range []string{"event: error\ndata: SECRET\n\n", "data: {\"type\":\"vendor.future\",\ndata: \"response\":{\"error\":{\"message\":\"SECRET\"}}}\n\n", "data: SECRET\nevent: response.failed\n\n", "data: {\"status\":\"failed\",\"message\":\"SECRET\"}", `{"error":{"message":"SECRET"}}`} {
		w := subReply(t, "/v1/responses", true, ": keep\n\n"+body)
		if !strings.HasPrefix(w.Body.String(), ": keep\n\n") || strings.Contains(w.Body.String(), "SECRET") || !strings.Contains(w.Body.String(), upstreamDiedMessage) {
			t.Fatal(w.Body.String())
		}
	}
	w := subReply(t, "/v1/responses", false, `{"error":{"message":"SECRET"}}`)
	if w.Code != 502 || strings.Contains(w.Body.String(), "SECRET") {
		t.Fatal(w.Code, w.Body.String())
	}
}
