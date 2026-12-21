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

	"github.com/Syuam/failover-gw/internal/config"
)

const anthropicVersion = "2023-06-01"

var completionSeq atomic.Uint64

// anthropicAdapter owns the conversion state for one Messages attempt.
type anthropicAdapter struct {
	version    string
	beta       string
	lastEvent  string
	model      string
	id         string
	created    int64
	sentFinish bool
	sentDone   bool
	usage      anthropicUsage
	tools      map[int]*anthropicStreamTool
	nextTool   int
}

func newAnthropicAdapter() *anthropicAdapter {
	return &anthropicAdapter{
		id:      fmt.Sprintf("chatcmpl-%d-%d", time.Now().UnixNano(), completionSeq.Add(1)),
		created: time.Now().Unix(),
	}
}

type openAIChatRequest struct {
	Model               string            `json:"model"`
	Effort              string            `json:"reasoning_effort"`
	Thinking            json.RawMessage   `json:"thinking"`
	OutputConfig        json.RawMessage   `json:"output_config"`
	ResponseFormat      json.RawMessage   `json:"response_format"`
	Messages            []openAIMessage   `json:"messages"`
	MaxCompletionTokens *int              `json:"max_completion_tokens"`
	Parallel            *bool             `json:"parallel_tool_calls"`
	CacheControl        json.RawMessage   `json:"cache_control"`
	MaxTokens           *int              `json:"max_tokens"`
	Temperature         *float64          `json:"temperature"`
	TopP                *float64          `json:"top_p"`
	Stop                json.RawMessage   `json:"stop"`
	Tools               []json.RawMessage `json:"tools"`
	ToolChoice          json.RawMessage   `json:"tool_choice"`
	Stream              bool              `json:"stream"`
}

type openAIMessage struct {
	Role       string            `json:"role"`
	Content    json.RawMessage   `json:"content"`
	ToolCallID string            `json:"tool_call_id"`
	ToolCalls  []json.RawMessage `json:"tool_calls"`
}

func (a *anthropicAdapter) buildRequest(ctx context.Context, up config.Upstream, model string, body []byte) (*http.Request, error) {
	var in openAIChatRequest
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, fmt.Errorf("%w: invalid request body", errUnsupported)
	}
	model, effort := targetEffort(model, in.Model, in.Effort)
	a.model = model

	messages, system, err := anthropicMessages(in.Messages)
	if err != nil {
		return nil, err
	}
	if in.MaxCompletionTokens != nil {
		in.MaxTokens = in.MaxCompletionTokens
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
	if err := anthropicOutput(payload, in, effort, maxTokens); err != nil {
		return nil, err
	}
	if system != nil {
		payload["system"] = system
	}
	if len(in.CacheControl) > 0 {
		payload["cache_control"] = in.CacheControl
	}
	if err := anthropicTools(payload, in); err != nil {
		return nil, err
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
	version := a.version
	if version == "" {
		version = anthropicVersion
	}
	req.Header.Set("anthropic-version", version)
	if a.beta != "" {
		req.Header.Set("anthropic-beta", a.beta)
	}
	if up.APIKey != "" {
		req.Header.Set("x-api-key", up.APIKey)
	}
	for k, v := range up.Headers {
		req.Header.Set(k, v)
	}
	return req, nil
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
	a.lastEvent = ""
	return a.convertEvent(payload, event)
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
	Content    []anthropicBlock `json:"content"`
	StopReason string           `json:"stop_reason"`
	Usage      anthropicUsage   `json:"usage"`
	Error      json.RawMessage  `json:"error"`
}

func (a *anthropicAdapter) effectiveBody(body []byte) bool {
	var resp anthropicResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return false
	}
	if len(resp.Error) > 0 && string(resp.Error) != "null" {
		return false
	}
	effective := false
	for _, block := range resp.Content {
		switch block.Type {
		case "text":
			effective = effective || block.Text != ""
		case "tool_use":
			if block.ID == "" || block.Name == "" || !anthropicObject(block.Input) {
				return false
			}
			effective = true
		}
	}
	return effective
}

func (a *anthropicAdapter) convertBody(body []byte) ([]byte, error) {
	var resp anthropicResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	var text strings.Builder
	var calls []any
	for _, block := range resp.Content {
		switch block.Type {
		case "text":
			text.WriteString(block.Text)
		case "tool_use":
			calls = append(calls, block.call(string(block.Input)))
		}
	}
	message := map[string]any{"role": "assistant", "content": text.String()}
	if len(calls) > 0 {
		message["tool_calls"] = calls
		if text.Len() == 0 {
			message["content"] = nil
		}
	}
	out := map[string]any{"id": a.id, "object": "chat.completion", "created": a.created, "model": a.model, "choices": []any{map[string]any{"index": 0, "message": message, "finish_reason": anthropicStopReason(resp.StopReason)}}}
	if usage := resp.Usage.openAI(); usage != nil {
		out["usage"] = usage
	}
	return json.Marshal(out)
}
