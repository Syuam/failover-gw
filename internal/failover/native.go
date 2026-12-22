package failover

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/Syuam/failover-gw/internal/config"
)

// PR normally converts Messages to Chat on OpenAI channels. Keep native
// endpoints native when PR selects them; never silently discard input items,
// cache controls, thinking signatures or built-in tools in a Chat conversion.
type nativeAdapter struct {
	allowExtensions                   bool // Sub native Responses only
	lastEvent                         string
	path, version, beta, event, route string
	emitted, compactDone              bool
	semantic                          bool // current validated Responses frame, independent of commit eligibility
}

func (n *nativeAdapter) buildRequest(ctx context.Context, up config.Upstream, model string, body []byte) (*http.Request, error) {
	var m map[string]json.RawMessage
	if json.Unmarshal(body, &m) != nil || m == nil {
		return nil, errUnsupported
	}
	var client, field string
	for k, v := range m {
		switch {
		case strings.EqualFold(k, "model"):
			if k != "model" || json.Unmarshal(v, &client) != nil {
				return nil, errUnsupported
			}
		case strings.EqualFold(k, "reasoning_effort"):
			if k != "reasoning_effort" || json.Unmarshal(v, &field) != nil {
				return nil, errUnsupported
			}
			delete(m, k)
		}
	}
	base, level := targetEffort(model, client, field)
	m["model"], _ = json.Marshal(base)
	if n.path == "/messages" && level != "" && m["thinking"] != nil {
		_, suffix := splitEffort(client)
		if field == "" && suffix == "" {
			level = ""
		} else {
			var x struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(m["thinking"], &x) != nil || (level == "none" && x.Type != "disabled") || (level != "none" && x.Type != "adaptive") {
				return nil, errUnsupported
			}
		}
	}
	if level != "" {
		key := "reasoning"
		if n.path == "/messages" {
			key = "output_config"
		}
		var params = map[string]json.RawMessage{}
		if raw, ok := m[key]; ok {
			if json.Unmarshal(raw, &params) != nil || params == nil {
				return nil, errUnsupported
			}
			var old string
			if v, ok := params["effort"]; ok && (json.Unmarshal(v, &old) != nil || !strings.EqualFold(old, level)) {
				return nil, errUnsupported
			}
		}
		if key == "output_config" {
			if level == "none" {
				m["thinking"] = json.RawMessage(`{"type":"disabled"}`)
				delete(params, "effort")
			} else {
				if level == "minimal" {
					level = "low"
				}
				if _, ok := m["thinking"]; !ok {
					m["thinking"] = json.RawMessage(`{"type":"adaptive"}`)
				}
			}
		}
		if key != "output_config" || level != "none" {
			params["effort"], _ = json.Marshal(level)
		}
		if len(params) > 0 {
			m[key], _ = json.Marshal(params)
		} else {
			delete(m, key)
		}
	}
	encoded, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, up.BaseURL+n.path, bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if n.path == "/messages" {
		if n.version == "" {
			n.version = "2023-06-01"
		}
		req.Header.Set("anthropic-version", n.version)
		if n.beta != "" {
			req.Header.Set("anthropic-beta", n.beta)
		}
		if up.APIKey != "" {
			req.Header.Set("x-api-key", up.APIKey)
		}
	}
	if (up.Kind != "anthropic" || n.path == "/responses") && up.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+up.APIKey)
	}
	for k, v := range up.Headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

type nativeItem struct {
	Type      string          `json:"type"`
	Encrypted json.RawMessage `json:"encrypted_content"`
	State     json.RawMessage `json:"status"`
	Text      string          `json:"text"`
	Refusal   string          `json:"refusal"`
	Thinking  string          `json:"thinking"`
	Partial   string          `json:"partial_json"`
	ID, Name  string
	Arguments json.RawMessage `json:"arguments"`
	Content   []nativeItem    `json:"content"`
}

// A completed compaction is opaque continuation state, not assistant text.
func (it nativeItem) compact() bool {
	return it.Type == "compaction" || it.Type == "compaction_summary"
}
func (it nativeItem) validCompact() bool {
	if !it.compact() {
		return false
	}
	var payload, state string
	if len(it.State) > 0 && (json.Unmarshal(it.State, &state) != nil || state != "completed") {
		return false
	}
	return json.Unmarshal(it.Encrypted, &payload) == nil && strings.TrimSpace(payload) != ""
}
func (it nativeItem) progress() bool {
	switch it.Type {
	case "input_json_delta":
		return strings.TrimSpace(it.Partial) != ""
	case "thinking_delta", "thinking":
		return strings.TrimSpace(it.Thinking) != ""
	case "tool_use", "server_tool_use", "function_call", "custom_tool_call", "image_generation_call", "computer_call", "web_search_call", "file_search_call", "mcp_call", "code_interpreter_call":
		return strings.TrimSpace(it.ID+it.Name) != "" || nonEmptyJSON(it.Arguments)
	}
	return it.visible()
}
func (it nativeItem) visible() bool {
	switch it.Type {
	case "reasoning", "thinking", "redacted_thinking", "compaction", "compaction_summary":
		return false
	case "tool_use", "server_tool_use", "function_call", "custom_tool_call", "image_generation_call", "computer_call", "web_search_call", "file_search_call", "mcp_call", "code_interpreter_call":
		return true
	}
	if strings.TrimSpace(it.Text+it.Refusal) != "" {
		return true
	}
	for _, c := range it.Content {
		if c.visible() {
			return true
		}
	}
	return false
}

type nativeResult struct {
	Status  string          `json:"status"`
	Error   json.RawMessage `json:"error"`
	Content []nativeItem    `json:"content"`
	Output  []nativeItem    `json:"output"`
}

func (n *nativeAdapter) success(v nativeResult, complete bool) bool {
	if nonEmptyJSON(v.Error) || v.Status == "failed" || v.Status == "cancelled" {
		return false
	}
	if n.path == "/responses" && complete && (v.Status == "completed" || v.Status == "") {
		// Some streams include the result only in output_item.done. Its frame
		// stays buffered until response.completed, so a later failure can fail over.
		ok := n.compactDone && len(v.Output) == 0
		for _, it := range v.Output {
			if it.validCompact() {
				ok = true
				break
			}
		}
		if ok {
			slog.Info("responses compaction accepted", "item_done", n.compactDone, "terminal_items", len(v.Output))
			return true
		}
	}
	items := v.Output
	if n.path == "/messages" {
		items = v.Content
	}
	for _, it := range items {
		if it.visible() {
			return true
		}
	}
	return false
}
func (n *nativeAdapter) effectiveBody(body []byte) bool {
	var result nativeResult
	return json.Unmarshal(body, &result) == nil && n.success(result, result.Status == "completed")
}
func (n *nativeAdapter) convertBody(body []byte) ([]byte, error) {
	return cleanWire(body, n.route), nil
}

func (n *nativeAdapter) feed(line []byte) (SniffResult, [][]byte) {
	n.semantic = false
	raw := bytes.TrimSpace(line)
	if n.allowExtensions && len(raw) == 0 {
		n.event = ""
	}
	if name, ok := bytes.CutPrefix(raw, []byte("event:")); ok {
		n.event = string(bytes.TrimSpace(name))
		return SniffActivity, nil
	}
	data, ok := bytes.CutPrefix(raw, []byte("data:"))
	if !ok {
		return SniffNothing, nil
	}
	var event struct {
		Type     string          `json:"type"`
		Delta    json.RawMessage `json:"delta"`
		Block    nativeItem      `json:"content_block"`
		Item     nativeItem      `json:"item"`
		Response nativeResult    `json:"response"`
		Error    json.RawMessage `json:"error"`
	}
	if json.Unmarshal(data, &event) != nil {
		n.lastEvent = "unparsed"
		return SniffNothing, nil
	}
	if n.event != "" && event.Type != "" && n.event != event.Type {
		return SniffFailed, [][]byte{nativeError(n.path)}
	}
	if event.Type == "" {
		event.Type = n.event
	}
	n.event = ""
	n.lastEvent = evidenceTag(event.Type)
	if nonEmptyJSON(event.Error) || event.Type == "error" || event.Type == "response.failed" || event.Type == "response.cancelled" {
		return SniffFailed, [][]byte{nativeError(n.path)}
	}
	if event.Type == "" || strings.ContainsAny(event.Type, "\r\n") {
		return SniffNothing, nil
	}
	// Transport metadata is neither output nor an API failure.
	if n.path == "/responses" {
		switch event.Type {
		case "codex.rate_limits", "codex.response.metadata", "responsesapi.websocket_timing":
			return SniffActivity, nil
		}
	}
	// Vendor events outside the Responses namespace are not model output.
	// Drop them before forwarding so private metadata cannot reach clients.
	// Keep rejecting explicit failures and recognizable Messages frames.
	if n.allowExtensions && !strings.HasPrefix(event.Type, "response.") {
		switch event.Type {
		case "message_start", "message_delta", "message_stop", "content_block_start", "content_block_delta", "content_block_stop", "chat.completion.chunk":
			return SniffFailed, [][]byte{nativeError(n.path)}
		}
		if nonEmptyJSON(event.Response.Error) || event.Response.Status == "failed" || event.Response.Status == "cancelled" {
			return SniffFailed, [][]byte{nativeError(n.path)}
		}
		return SniffActivity, nil
	}
	// Reject cross-protocol SSE before any incompatible bytes can commit.
	if (n.path == "/responses") != strings.HasPrefix(event.Type, "response.") {
		return SniffFailed, [][]byte{nativeError(n.path)}
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(data, &root) != nil {
		return SniffNothing, nil
	}
	for _, name := range []string{"message", "response"} {
		if inner, ok := root[name]; ok {
			root[name] = cleanWire(inner, n.route)
		}
	}
	// Count structural output (including an empty reasoning item), never
	// transport activity, lifecycle metadata or arbitrary vendor extensions.
	switch event.Type {
	case "response.output_item.added", "response.output_item.done":
		n.semantic = event.Item.Type != ""
	case "response.content_part.added", "response.reasoning_summary_part.added":
		n.semantic = nonEmptyJSON(root["part"])
	}
	encoded, _ := json.Marshal(root)
	frame := [][]byte{[]byte("event: " + event.Type + "\ndata: " + string(cleanWire(encoded, "")) + "\n\n")}
	switch event.Type {
	case "response.completed", "response.incomplete":
		if n.success(event.Response, event.Type == "response.completed") {
			return SniffComplete, frame
		}
		return SniffTerminal, frame
	case "message_stop":
		return SniffTerminal, frame
	case "response.output_text.delta", "response.refusal.delta", "response.function_call_arguments.delta", "response.reasoning_text.delta", "response.reasoning_summary_text.delta", "response.custom_tool_call_input.delta":
		if nonEmptyJSON(event.Delta) {
			return SniffEffective, frame
		}
	case "response.output_item.added", "response.output_item.done":
		if n.path == "/responses" && event.Type == "response.output_item.done" && event.Item.validCompact() {
			n.compactDone = true
		}
		if event.Type == "response.output_item.done" && n.emitted {
			return SniffActivity, frame
		}
		if event.Item.progress() {
			return SniffEffective, frame
		}
	case "content_block_start":
		if event.Block.progress() {
			return SniffEffective, frame
		}
	case "content_block_delta":
		var d nativeItem
		if json.Unmarshal(event.Delta, &d) == nil && d.progress() {
			return SniffEffective, frame
		}
	}
	return SniffActivity, frame
}
func nativeError(path string) []byte {
	payload, _ := json.Marshal(map[string]any{"type": "error", "error": map[string]string{"type": "api_error", "message": upstreamDiedMessage}, "message": upstreamDiedMessage, "code": "server_error"})
	return []byte("event: error\ndata: " + string(payload) + "\n\n")
}
