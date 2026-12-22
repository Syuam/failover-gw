package failover

import (
	"bytes"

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
	for _, body := range []string{`data: {"type":"response.failed","response":{"error":{"message":"PRIVATE"}}}`, `data: {"type":"error","error":{"message":"PRIVATE"}}`, `data: {"type":"vendor.finished"}`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) }))
		defer srv.Close()
		cfg := testConfig(t, srv.URL, srv.URL, time.Second, time.Second)
		cfg.StatusOrRefusedOnly = true
		e := newTestEngine(t, cfg)
		var logs bytes.Buffer
		e.log = slog.New(slog.NewJSONHandler(&logs, nil))
		req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"input":"test","model":"m","stream":true}`))
		w := httptest.NewRecorder()
		e.ServeHTTP(w, req)
		if w.Code != 200 || w.Body.String() != body || logs.Len() != 0 {
			t.Fatal(w.Code, logs.String())
		}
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
