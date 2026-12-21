package failover

import (
	"bytes"
	"encoding/json"
	"time"
)

// Only constants may escape the parser, never an upstream message or code.
type streamFault string

func (f streamFault) Error() string { return string(f) }

type wireFault struct {
	Code string `json:"code"`
	Type string `json:"type"`
}

func classifyFrame(line []byte, fallback streamFault) streamFault {
	if len(line) > 64<<10 {
		return fallback
	}
	raw := bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(line), []byte("data:")))
	var e struct {
		wireFault
		Error    wireFault `json:"error"`
		Response struct {
			Error wireFault `json:"error"`
		} `json:"response"`
	}
	if json.Unmarshal(raw, &e) != nil {
		return fallback
	}
	for _, v := range []string{e.Response.Error.Code, e.Error.Code, e.Code, e.Response.Error.Type, e.Error.Type, e.Type} {
		switch v {
		case "context_length_exceeded", "context_window_exceeded", "input_too_long":
			return "context_limit"
		case "rate_limit_exceeded", "rate_limit_error", "too_many_requests":
			return "rate_limit"
		case "insufficient_quota", "billing_hard_limit_reached":
			return "quota"
		case "invalid_api_key", "authentication_error", "permission_error":
			return "auth_error"
		case "invalid_request_error":
			return "invalid_request"
		case "server_error", "overloaded_error", "internal_server_error":
			return "server_error"
		}
	}
	switch e.Type {
	case "response.failed":
		return "stream_failed"
	case "response.cancelled":
		return "stream_cancelled"
	case "error":
		return "stream_event_error"
	}
	if e.Error != (wireFault{}) {
		return "stream_event_error"
	}
	return fallback
}

// Advisory for the trusted outer pool only. Never suppress the first pass,
// shortened chains, transport failures or backpressure retries.
func exhaustedLongPass(path string, tokens int, elapsed time.Duration, targets int, failed map[string]bool) bool {
	return path == "/v1/responses" && tokens >= 300000 && elapsed >= 120*time.Second && targets >= 4 && len(failed) == targets
}
func repeatRisk(err error) bool {
	switch err {
	case streamFault("empty_terminal"), streamFault("empty_metadata"), streamFault("empty_eof"), streamFault("stream_failed"), streamFault("stream_event_error"), streamFault("context_limit"), streamFault("invalid_request"), streamFault("stream_protocol"), streamFault("non_sse_error"):
		return true
	}
	return false
}

// Five or more independent no-output failures plus exactly one HTTP 200
// that drained its first-output budget. No network or HTTP failures qualify.
func (a *auditChain) withSingleSilentWindow(failed map[string]bool, targets int) map[string]bool {
	if a == nil || len(failed) < 5 || len(failed)+1 != targets || len(a.rows) != targets {
		return failed
	}
	silent := ""
	for _, row := range a.rows {
		if row.Status != 200 || row.OutputCount != 0 {
			return failed
		}
		if row.Reason == "timeout" && row.WindowMS > 0 && row.MS*100 >= row.WindowMS*99 && silent == "" {
			silent = row.Channel
		} else if !failed[row.Channel] {
			return failed
		}
	}
	if silent != "" {
		failed[silent] = true
	}
	return failed
}
