package failover

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/yourorg/failover-gw/internal/config"
)

const anthropicVersion = "2023-06-01"

var completionSeq atomic.Uint64

// anthropicAdapter speaks the Anthropic Messages API for text-only requests
// and renders the result as OpenAI chat completions. Tool calls, images and
// OpenAI `tool` messages are rejected with a request fault until the full
// converter lands.
type anthropicAdapter struct {
	lastEvent  string
	model      string
	id         string
	created    int64
	sentFinish bool
	sentDone   bool
}

func newAnthropicAdapter() *anthropicAdapter {
	return &anthropicAdapter{
		id:      fmt.Sprintf("chatcmpl-%d-%d", time.Now().UnixNano(), completionSeq.Add(1)),
		created: time.Now().Unix(),
	}
}

type openAIChatRequest struct {
	Model       string            `json:"model"`
	Messages    []openAIMessage   `json:"messages"`
	MaxTokens   *int              `json:"max_tokens"`
	Temperature *float64          `json:"temperature"`
	TopP        *float64          `json:"top_p"`
	Stop        json.RawMessage   `json:"stop"`
	Tools       []json.RawMessage `json:"tools"`
	ToolChoice  json.RawMessage   `json:"tool_choice"`
	Stream      bool              `json:"stream"`
}

type openAIMessage struct {
	Role      string            `json:"role"`
	Content   json.RawMessage   `json:"content"`
	ToolCalls []json.RawMessage `json:"tool_calls"`
}

func (a *anthropicAdapter) buildRequest(ctx context.Context, up config.Upstream, model string, body []byte) (*http.Request, error) {
	var in openAIChatRequest
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, fmt.Errorf("%w: invalid request body", errUnsupported)
	}
	if len(in.Tools) > 0 || len(in.ToolChoice) > 0 {
		return nil, fmt.Errorf("%w: tools/tool_choice on an anthropic upstream", errUnsupported)
	}
	a.model = model

	type anthropicMessage struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	var system []string
	messages := make([]anthropicMessage, 0, len(in.Messages))
	for _, m := range in.Messages {
		if len(m.ToolCalls) > 0 {
			return nil, fmt.Errorf("%w: assistant tool_calls on an anthropic upstream", errUnsupported)
		}
		text, err := openAIContentText(m.Content)
		if err != nil {
			return nil, err
		}
		switch m.Role {
		case "system":
			system = append(system, text)
		case "user", "assistant":
			messages = append(messages, anthropicMessage{Role: m.Role, Content: text})
		default:
			return nil, fmt.Errorf("%w: message role %q", errUnsupported, m.Role)
		}
	}
	if len(messages) == 0 {
		return nil, fmt.Errorf("%w: no user/assistant messages", errUnsupported)
	}

	maxTokens := 4096
	if in.MaxTokens != nil && *in.MaxTokens > 0 {
		maxTokens = *in.MaxTokens
	}
	payload := map[string]any{
		"model":      model,
		"max_tokens": maxTokens,
		"messages":   messages,
		"stream":     in.Stream,
	}
	if len(system) > 0 {
		payload["system"] = strings.Join(system, "\n\n")
	}
	if in.Temperature != nil {
		payload["temperature"] = *in.Temperature
	}
	if in.TopP != nil {
		payload["top_p"] = *in.TopP
	}
	if stops := openAIStopSequences(in.Stop); len(stops) > 0 {
		payload["stop_sequences"] = stops
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, up.BaseURL+"/messages", bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream, application/json")
	req.Header.Set("anthropic-version", anthropicVersion)
	if up.APIKey != "" {
		req.Header.Set("x-api-key", up.APIKey)
	}
	for k, v := range up.Headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

func openAIContentText(raw json.RawMessage) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text, nil
	}
	var parts []struct {
		Type     string          `json:"type"`
		Text     string          `json:"text"`
		ImageURL json.RawMessage `json:"image_url"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return "", fmt.Errorf("%w: message content", errUnsupported)
	}
	var out strings.Builder
	for _, part := range parts {
		if part.Type != "text" {
			return "", fmt.Errorf("%w: content part %q on an anthropic upstream", errUnsupported, part.Type)
		}
		out.WriteString(part.Text)
	}
	return out.String(), nil
}

func openAIStopSequences(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var one string
	if err := json.Unmarshal(raw, &one); err == nil {
		if one == "" {
			return nil
		}
		return []string{one}
	}
	var many []string
	if err := json.Unmarshal(raw, &many); err == nil {
		return many
	}
	return nil
}

func (a *anthropicAdapter) feed(line []byte) (SniffResult, [][]byte) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return SniffNothing, nil
	}
	if event, ok := bytes.CutPrefix(trimmed, []byte("event:")); ok {
		a.lastEvent = strings.TrimSpace(string(event))
		return SniffNothing, nil
	}
	data, ok := bytes.CutPrefix(trimmed, []byte("data:"))
	if !ok {
		return SniffNothing, nil
	}
	payload := bytes.TrimSpace(data)
	if len(payload) == 0 {
		return SniffNothing, nil
	}
	event := a.lastEvent
	if event == "" {
		var probe struct {
			Type string `json:"type"`
		}
		_ = json.Unmarshal(payload, &probe)
		event = probe.Type
	}

	switch event {
	case "message_start":
		return SniffActivity, [][]byte{a.chunk(map[string]any{"role": "assistant"}, nil)}
	case "content_block_start":
		var ev struct {
			ContentBlock struct {
				Type string `json:"type"`
			} `json:"content_block"`
		}
		if json.Unmarshal(payload, &ev) == nil && ev.ContentBlock.Type == "tool_use" {
			return SniffEffective, [][]byte{a.chunk(map[string]any{"tool_calls": []any{map[string]any{"index": 0, "type": "function"}}}, nil)}
		}
		return SniffActivity, nil
	case "content_block_delta":
		var ev struct {
			Delta struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"delta"`
		}
		if err := json.Unmarshal(payload, &ev); err != nil {
			return SniffNothing, nil
		}
		if ev.Delta.Type == "text_delta" && ev.Delta.Text != "" {
			return SniffEffective, [][]byte{a.chunk(map[string]any{"content": ev.Delta.Text}, nil)}
		}
		return SniffActivity, nil
	case "message_delta":
		var ev struct {
			Delta struct {
				StopReason string `json:"stop_reason"`
			} `json:"delta"`
		}
		_ = json.Unmarshal(payload, &ev)
		if a.sentFinish {
			return SniffActivity, nil
		}
		a.sentFinish = true
		return SniffActivity, [][]byte{a.chunk(map[string]any{}, anthropicStopReason(ev.Delta.StopReason))}
	case "message_stop":
		if a.sentDone {
			return SniffTerminal, nil
		}
		a.sentDone = true
		return SniffTerminal, [][]byte{[]byte("data: [DONE]\n\n")}
	case "error":
		var ev struct {
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(payload, &ev)
		frame, _ := json.Marshal(map[string]any{
			"error": map[string]any{"message": "upstream stream error", "type": ev.Error.Type},
		})
		return SniffTerminal, [][]byte{append(append([]byte("data: "), frame...), '\n', '\n')}
	case "ping":
		return SniffNothing, nil
	default:
		return SniffNothing, nil
	}
}

func (a *anthropicAdapter) chunk(delta map[string]any, finish any) []byte {
	frame := map[string]any{
		"id":      a.id,
		"object":  "chat.completion.chunk",
		"created": a.created,
		"model":   a.model,
		"choices": []any{map[string]any{
			"index":         0,
			"delta":         delta,
			"finish_reason": finish,
		}},
	}
	encoded, _ := json.Marshal(frame)
	return append(append([]byte("data: "), encoded...), '\n', '\n')
}

func anthropicStopReason(reason string) string {
	switch reason {
	case "end_turn", "stop_sequence":
		return "stop"
	case "max_tokens":
		return "length"
	case "tool_use":
		return "tool_calls"
	case "refusal":
		return "content_filter"
	default:
		return "stop"
	}
}

type anthropicResponse struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
	Usage      struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

func (a *anthropicAdapter) effectiveBody(body []byte) bool {
	var resp anthropicResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return false
	}
	for _, block := range resp.Content {
		if (block.Type == "text" && block.Text != "") || block.Type == "tool_use" {
			return true
		}
	}
	return false
}

func (a *anthropicAdapter) convertBody(body []byte) ([]byte, error) {
	var resp anthropicResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	var text strings.Builder
	for _, block := range resp.Content {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}
	out := map[string]any{
		"id":      a.id,
		"object":  "chat.completion",
		"created": a.created,
		"model":   a.model,
		"choices": []any{map[string]any{
			"index":         0,
			"message":       map[string]any{"role": "assistant", "content": text.String()},
			"finish_reason": anthropicStopReason(resp.StopReason),
		}},
		"usage": map[string]any{
			"prompt_tokens":     resp.Usage.InputTokens,
			"completion_tokens": resp.Usage.OutputTokens,
			"total_tokens":      resp.Usage.InputTokens + resp.Usage.OutputTokens,
		},
	}
	return json.Marshal(out)
}
