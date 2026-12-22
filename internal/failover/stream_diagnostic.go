package failover

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strconv"
	"syscall"
	"time"
)

// Never retain SSE payloads, free-form error strings or supplier request headers.
// The request handle joins journal entries to the existing quality audit.
type streamDiagnostic struct {
	last, declared, code, summary, reason string
	lastData                              time.Time
}

func safeStreamCode(raw json.RawMessage) string {
	s := string(bytes.TrimSpace(raw))
	if len(s) > 80 {
		return "redacted"
	}
	if len(s) > 0 && s[0] == '"' {
		if json.Unmarshal(raw, &s) != nil {
			return "redacted"
		}
	}
	if len(s) == 3 {
		if n, err := strconv.Atoi(s); err == nil && n >= 100 && n <= 599 {
			return s
		}
	}
	switch s {
	case "", "null":
		return ""
	case "context_length_exceeded", "context_window_exceeded", "input_too_long", "rate_limit_exceeded", "rate_limit_error", "too_many_requests", "insufficient_quota", "billing_hard_limit_reached", "invalid_api_key", "authentication_error", "permission_error", "invalid_request_error", "server_error", "overloaded_error", "internal_server_error", "api_error", "model_not_found", "content_filter", "content_policy_violation", "request_timeout", "timeout", "upstream_error", "service_unavailable", "invalid_request", "insufficient_balance", "usage_limit_reached", "response_failed", "stream_error", "upstream_timeout", "unsupported_model", "invalid_prompt", "model_overloaded":
		return s
	}
	return "redacted"
}

func (d *streamDiagnostic) failed(line []byte, declared string) {
	d.reason = "protocol_mismatch"
	d.declared = evidenceTag(declared)
	if len(line) > 64<<10 {
		d.reason = "unclassified_large_frame"
		return
	}
	raw := bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(line), []byte("data:")))
	var v struct {
		Type        string
		Code, Error json.RawMessage
		Response    struct{ Error json.RawMessage }
	}
	if json.Unmarshal(raw, &v) != nil {
		d.last = "unparsed"
		return
	}
	if v.Type == "" {
		v.Type = declared
	}
	d.last = evidenceTag(v.Type)
	var detail struct{ Code, Type json.RawMessage }
	payload := v.Error
	if nonEmptyJSON(v.Response.Error) {
		payload = v.Response.Error
	}
	_ = json.Unmarshal(payload, &detail)
	for _, field := range []json.RawMessage{detail.Code, v.Code, detail.Type} {
		if d.code = safeStreamCode(field); d.code != "" {
			break
		}
	}
	d.summary = string(classifyFrame(line, "unclassified"))
	if declared != "" && declared != v.Type {
		return
	}
	switch v.Type {
	case "response.failed":
		d.reason = "upstream_response_failed"
	case "response.cancelled":
		d.reason = "upstream_response_cancelled"
	case "error":
		d.reason = "upstream_error_event"
	default:
		if nonEmptyJSON(payload) {
			d.reason = "upstream_error_event"
		}
	}
}

func (d *streamDiagnostic) classify(result hopOutcome, err error) string {
	var ne net.Error
	switch {
	case result == outcomeClientGone:
		return "downstream_canceled"
	case result == outcomeWindow || errors.Is(err, ErrWindow):
		return "gateway_timeout"
	case d.reason != "":
		return d.reason
	case errors.Is(err, errLineTooLong):
		return "sse_line_too_large"
	case errors.Is(err, syscall.ECONNRESET):
		return "upstream_connection_reset"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "upstream_truncated_read"
	case errors.Is(err, io.EOF):
		return "upstream_early_eof"
	case errors.As(err, &ne) && ne.Timeout():
		return "upstream_read_timeout"
	default:
		return "upstream_read_error"
	}
}

func (e *Engine) logStreamFailure(chain *auditChain, p *outputProgress, result hopOutcome, cause error, started, first time.Time, budget time.Duration, channel, model string, status int) {
	d := &p.diag
	reason := d.classify(result, cause)
	var req string
	if chain != nil {
		req = chain.id
		if result == outcomeInterrupted {
			chain.rows[len(chain.rows)-1].Reason = reason
		}
	} else {
		req = eventReqID()
	}
	var firstMS, idleMS int64 = -1, -1
	if !first.IsZero() {
		firstMS = first.Sub(started).Milliseconds()
	}
	if !d.lastData.IsZero() {
		idleMS = time.Since(d.lastData).Milliseconds()
	}
	e.log.Warn("stream_diagnostic", "req", req, "channel", channel, "model", model,
		"status", status, "reason", reason, "code", d.code, "summary", d.summary,
		"last_event", d.last, "declared_event", d.declared, "output_count", p.count,
		"first_ms", firstMS, "elapsed_ms", time.Since(started).Milliseconds(),
		"idle_ms", idleMS, "budget_ms", budget.Milliseconds())
}
