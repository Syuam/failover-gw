package failover

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/quality"
)

func TestSubDiagnosticWire(t *testing.T) {
	for _, tc := range []struct {
		name, body, reason, code, last string
		count                          float64
	}{
		{"nested", `data: {"type":"response.failed","response":{"error":{"code":"rate_limit_exceeded","message":"SECRET"}}}`, "upstream_response_failed", "rate_limit_exceeded", "response.failed", 0},
		{"unknown", `data: {"type":"error","error":{"code":"SECRET","message":"SECRET"}}`, "upstream_error_event", "redacted", "error", 0},
		{"numeric", `data: {"type":"error","error":{"code":503}}`, "upstream_error_event", "503", "error", 0},
		{"cancel", `data: {"type":"response.cancelled"}`, "upstream_response_cancelled", "", "response.cancelled", 0},
		{"mismatch", "event: response.created\ndata: {\"type\":\"response.failed\"}", "protocol_mismatch", "", "response.failed", 0},
		{"eof", `data: {"type":"response.created"}`, "upstream_early_eof", "", "response.created", 0},
		{"partial", `data: {"type":"response.output_text.delta","delta":"hello"}`, "upstream_early_eof", "", "response.output_text.delta", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, tc.body+"\n\n")
			}))
			defer srv.Close()
			cfg := testConfig(t, srv.URL, srv.URL, time.Second, time.Second)
			cfg.StatusOrRefusedOnly = true
			e := newTestEngine(t, cfg)
			var logs bytes.Buffer
			e.log = slog.New(slog.NewJSONHandler(&logs, nil))
			req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"input":"SECRET","model":"m","stream":true}`))
			w := httptest.NewRecorder()
			e.ServeHTTP(w, req)
			wireOK := strings.Contains(w.Body.String(), upstreamDiedMessage)
			if tc.reason == "upstream_early_eof" {
				wireOK = w.Body.String() == tc.body+"\n\n"
			}
			if w.Code != 200 || !wireOK || strings.Contains(w.Body.String()+logs.String(), "SECRET") {
				t.Fatalf("unexpected wire or log for %s", tc.name)
			}
			var entry map[string]any
			if err := json.Unmarshal(logs.Bytes(), &entry); err != nil || entry["msg"] != "stream_diagnostic" || entry["reason"] != tc.reason || entry["code"] != tc.code || entry["last_event"] != tc.last || entry["output_count"] != tc.count || len(fmt.Sprint(entry["req"])) != 32 {
				t.Fatal(err, logs.String())
			}
		})
	}
}
func TestSubDiagnosticTransport(t *testing.T) {
	for _, tc := range []struct {
		result hopOutcome
		err    error
		want   string
	}{
		{outcomeInterrupted, fmt.Errorf("read: %w", syscall.ECONNRESET), "upstream_connection_reset"},
		{outcomeInterrupted, ErrWindow, "gateway_timeout"}, {outcomeClientGone, io.ErrClosedPipe, "downstream_canceled"},
		{outcomeInterrupted, errLineTooLong, "sse_line_too_large"}, {outcomeInterrupted, io.ErrUnexpectedEOF, "upstream_truncated_read"},
	} {
		var buf bytes.Buffer
		e := &Engine{log: slog.New(slog.NewJSONHandler(&buf, nil))}
		c := &auditChain{id: "join-id", rows: []quality.Attempt{{Reason: "canceled"}}}
		e.logStreamFailure(c, &outputProgress{}, tc.result, tc.err, time.Now(), time.Time{}, time.Minute, "test", "m", 200)
		if !strings.Contains(buf.String(), tc.want) || !strings.Contains(buf.String(), "join-id") || tc.result == outcomeInterrupted && c.rows[0].Reason != tc.want || tc.result == outcomeClientGone && c.rows[0].Reason != "canceled" {
			t.Fatal(buf.String(), c.rows)
		}
	}
}
