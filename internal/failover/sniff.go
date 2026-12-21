package failover

import (
	"bytes"
	"encoding/json"
	"strings"
)

// SniffResult classifies one SSE line from an upstream stream.
type SniffResult int

const (
	SniffNothing SniffResult = iota
	// SniffActivity means the upstream is working (role frame,
	// keepalive) but nothing the customer may see has arrived yet.
	SniffActivity
	// SniffEffective means visible content or a tool call reached the stream.
	// From this point the hop can never be replayed.
	SniffEffective
	// SniffTerminal means the stream finished without effective content.
	SniffTerminal
	// SniffComplete is a terminal event carrying the entire visible response.
	SniffComplete
	// SniffFailed stops the hop without exposing supplier error details.
	SniffFailed
)

// Sniffer inspects upstream SSE lines without buffering the whole response.
// Only the OpenAI chat stream shape is understood today.
type Sniffer struct {
	Kind string
}

// Feed classifies one line including its trailing newline.
func (s *Sniffer) Feed(line []byte) SniffResult {
	payload, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
	if !ok {
		return SniffNothing
	}
	payload = bytes.TrimSpace(payload)
	if len(payload) == 0 {
		return SniffNothing
	}
	if string(payload) == "[DONE]" {
		return SniffTerminal
	}
	var frame struct {
		Error   json.RawMessage `json:"error"`
		Choices []struct {
			Delta struct {
				Content       json.RawMessage   `json:"content"`
				Reasoning     json.RawMessage   `json:"reasoning_content"`
				ReasoningText json.RawMessage   `json:"reasoning"`
				Refusal       string            `json:"refusal"`
				ToolCalls     []json.RawMessage `json:"tool_calls"`
				FunctionCall  json.RawMessage   `json:"function_call"`
				Role          string            `json:"role"`
			} `json:"delta"`
			FinishReason json.RawMessage `json:"finish_reason"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(payload, &frame); err != nil {
		return SniffNothing
	}
	if nonEmptyJSON(frame.Error) {
		return SniffFailed
	}
	activity := false
	for _, ch := range frame.Choices {
		for _, call := range ch.Delta.ToolCalls {
			if toolProgress(call) {
				return SniffEffective
			}
		}
		if chatProgress(ch.Delta.Content) || chatProgress(ch.Delta.Reasoning) || chatProgress(ch.Delta.ReasoningText) || strings.TrimSpace(ch.Delta.Refusal) != "" || toolProgress(ch.Delta.FunctionCall) {
			return SniffEffective
		}
		if ch.Delta.Role != "" {
			activity = true
		}
		if nonEmptyJSON(ch.FinishReason) {
			activity = true
		}
	}
	if activity {
		return SniffActivity
	}
	return SniffNothing
}

func toolProgress(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var t struct {
		ID, Name, Arguments string
		Function            struct{ Name, Arguments string }
	}
	return json.Unmarshal(raw, &t) == nil && strings.TrimSpace(t.ID+t.Name+t.Arguments+t.Function.Name+t.Function.Arguments) != ""
}
func chatProgress(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	if raw[0] == '"' {
		return nonEmptyJSON(raw)
	}
	var parts []struct{ Text, Refusal string }
	if json.Unmarshal(raw, &parts) == nil {
		for _, p := range parts {
			if strings.TrimSpace(p.Text+p.Refusal) != "" {
				return true
			}
		}
	}
	return false
}

// EffectiveBody reports whether a complete (non-stream) OpenAI chat response
// carries visible content or a tool call.
func EffectiveBody(body []byte) bool {
	var resp struct {
		Choices []struct {
			Message struct {
				Content   json.RawMessage   `json:"content"`
				ToolCalls []json.RawMessage `json:"tool_calls"`
			} `json:"message"`
			Text json.RawMessage `json:"text"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return false
	}
	for _, ch := range resp.Choices {
		if nonEmptyJSON(ch.Message.Content) || len(ch.Message.ToolCalls) > 0 || nonEmptyJSON(ch.Text) {
			return true
		}
	}
	return false
}

// nonEmptyJSON reports whether raw is a JSON value that carries something:
// a non-empty string, a non-empty array/object, or a non-null scalar.
func nonEmptyJSON(raw json.RawMessage) bool {
	v := bytes.TrimSpace(raw)
	if len(v) == 0 || bytes.Equal(v, []byte("null")) {
		return false
	}
	if v[0] == '"' {
		var s string
		if err := json.Unmarshal(v, &s); err == nil {
			return strings.TrimSpace(s) != ""
		}
		return true
	}
	if v[0] == '[' {
		return string(v) != "[]"
	}
	if v[0] == '{' {
		return string(v) != "{}"
	}
	return true
}
