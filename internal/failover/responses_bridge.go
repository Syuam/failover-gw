package failover

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Syuam/failover-gw/internal/config"
)

// Stateless text only, one instance per Messages attempt. Never echo system
// instructions, physical model names or arbitrary upstream metadata.
const bridgeMaxText = 512 << 10
const bridgeMaxParts = 256

type responsesBridge struct {
	model, id, itemID            string
	created                      int64
	seq, size                    int
	event, reason                string
	started, open, visible, done bool
	text                         strings.Builder
	parts                        []map[string]any
	usage                        anthropicUsage
}

func newResponsesBridge(base string) adapter {
	now := time.Now()
	id := fmt.Sprintf("%d_%d", now.UnixNano(), completionSeq.Add(1))
	model, _ := splitEffort(base)
	return &responsesBridge{model: model, id: "resp_" + id, itemID: "msg_" + id, created: now.Unix()}
}

// Reject duplicate, case-folded, null and unknown fields, including nested ones.
func bridgeObject(raw []byte, allowed ...string) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return nil, errUnsupported
	}
	obj := make(map[string]json.RawMessage)
	for d.More() {
		tok, err := d.Token()
		key, ok := tok.(string)
		if err != nil || !ok || !slices.Contains(allowed, key) || obj[key] != nil {
			return nil, errUnsupported
		}
		var v json.RawMessage
		if d.Decode(&v) != nil || bytes.Equal(v, []byte("null")) {
			return nil, errUnsupported
		}
		obj[key] = v
	}
	if _, err := d.Token(); err != nil {
		return nil, errUnsupported
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errUnsupported
	}
	return obj, nil
}

// Called only with validated RawMessage fields from bridgeObject.
func bridgeArray(raw []byte) ([]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := d.Token(); err != nil || tok != json.Delim('[') {
		return nil, errUnsupported
	}
	var items []json.RawMessage
	for d.More() {
		var v json.RawMessage
		if len(items) >= bridgeMaxParts || d.Decode(&v) != nil {
			return nil, errUnsupported
		}
		items = append(items, v)
	}
	if len(items) == 0 {
		return nil, errUnsupported
	}
	return items, nil
}

func bridgeInput(raw json.RawMessage) ([]map[string]any, error) {
	var text string
	if json.Unmarshal(raw, &text) == nil && strings.TrimSpace(text) != "" {
		return []map[string]any{{"role": "user", "content": text}}, nil
	}
	items, err := bridgeArray(raw)
	if err != nil || len(items)%2 == 0 {
		return nil, errUnsupported
	}
	messages := make([]map[string]any, 0, len(items))
	for i, item := range items {
		m, err := bridgeObject(item, "type", "role", "content")
		var kind, role string
		if err != nil || (m["type"] != nil && (json.Unmarshal(m["type"], &kind) != nil || kind != "message")) || json.Unmarshal(m["role"], &role) != nil {
			return nil, errUnsupported
		}
		want := "user"
		if i%2 == 1 {
			want = "assistant"
		}
		if role != want {
			return nil, errUnsupported
		}
		out := map[string]any{"role": role}
		if json.Unmarshal(m["content"], &text) == nil && strings.TrimSpace(text) != "" {
			out["content"] = text
		} else {
			parts, err := bridgeArray(m["content"])
			if err != nil {
				return nil, err
			}
			var blocks []map[string]string
			for _, p := range parts {
				v, err := bridgeObject(p, "type", "text")
				if err != nil || json.Unmarshal(v["type"], &kind) != nil || (kind != "input_text" && !(role == "assistant" && kind == "output_text")) || json.Unmarshal(v["text"], &text) != nil || strings.TrimSpace(text) == "" {
					return nil, errUnsupported
				}
				blocks = append(blocks, map[string]string{"type": "text", "text": text})
			}
			out["content"] = blocks
		}
		messages = append(messages, out)
	}
	return messages, nil
}

func (b *responsesBridge) buildRequest(ctx context.Context, up config.Upstream, model string, body []byte) (*http.Request, error) {
	// Never reinterpret a detached array as a single user string.
	if ctx.Value(partsKey{}) != nil || len(body) > 1<<20 || !utf8.Valid(body) {
		return nil, errUnsupported
	}
	in, err := bridgeObject(body, "model", "instructions", "input", "stream", "store", "max_output_tokens", "temperature", "top_p")
	if err != nil {
		return nil, err
	}
	var client, instructions string
	var stream, store bool
	limit := 4096 // same default as Chat -> Messages
	if json.Unmarshal(in["model"], &client) != nil || client == "" ||
		(in["instructions"] != nil && json.Unmarshal(in["instructions"], &instructions) != nil) ||
		(in["stream"] != nil && json.Unmarshal(in["stream"], &stream) != nil) ||
		(in["store"] != nil && (json.Unmarshal(in["store"], &store) != nil || store)) ||
		(in["max_output_tokens"] != nil && (json.Unmarshal(in["max_output_tokens"], &limit) != nil || limit <= 0)) ||
		(in["temperature"] != nil && in["top_p"] != nil) {
		return nil, errUnsupported
	}
	if _, level := targetEffort(model, client, ""); level != "" {
		return nil, errUnsupported
	}
	messages, err := bridgeInput(in["input"])
	if err != nil {
		return nil, err
	}
	payload := map[string]any{"model": client, "messages": messages, "stream": stream, "max_tokens": limit}
	if in["instructions"] != nil {
		payload["system"] = instructions
	}
	for _, name := range []string{"temperature", "top_p"} {
		if raw := in[name]; raw != nil {
			var value float64
			if json.Unmarshal(raw, &value) != nil || value < 0 || value > 1 {
				return nil, errUnsupported
			}
			payload[name] = raw
		}
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return (&nativeAdapter{path: "/messages"}).buildRequest(ctx, up, model, encoded)
}

// One cumulative snapshot. Responses input includes cache; the trusted PR
// snapshot separates fresh input, reads and writes. Splits are subsets of writes.
func bridgeUsage(u anthropicUsage) map[string]any {
	usage := u.openAI()
	if usage == nil || u.Output <= 0 {
		return nil
	}
	usage["input_tokens_details"] = usage["prompt_tokens_details"]
	usage["output_tokens_details"] = usage["completion_tokens_details"]
	for _, k := range []string{"prompt_tokens_details", "completion_tokens_details", "prompt_tokens", "completion_tokens"} {
		delete(usage, k)
	}
	return usage
}

func bridgeStatus(stop string) (string, any) {
	switch stop {
	case "end_turn":
		return "completed", nil
	case "max_tokens":
		return "incomplete", map[string]string{"reason": "max_output_tokens"}
	case "refusal":
		return "incomplete", map[string]string{"reason": "content_filter"}
	}
	return "", nil
}

func bridgePart(text string) map[string]any {
	return map[string]any{"type": "output_text", "text": text, "annotations": []any{}, "logprobs": []any{}}
}

func (b *responsesBridge) item(status string, parts []map[string]any) map[string]any {
	return map[string]any{"type": "message", "role": "assistant", "id": b.itemID, "status": status, "content": parts}
}

func (b *responsesBridge) response(status string, details any, parts []map[string]any, usage map[string]any) map[string]any {
	output := []any{}
	if len(parts) != 0 {
		output = append(output, b.item(status, parts))
	}
	return map[string]any{"object": "response", "id": b.id, "model": b.model, "created_at": b.created, "status": status, "error": nil, "incomplete_details": details, "store": false, "output": output, "usage": usage}
}

type bridgeBlock struct {
	Type      string            `json:"type"`
	Text      string            `json:"text"`
	Citations []json.RawMessage `json:"citations"`
}

func (b *responsesBridge) effectiveBody(raw []byte) bool {
	_, err := b.decode(raw)
	return err == nil
}

func (b *responsesBridge) convertBody(raw []byte) ([]byte, error) {
	out, err := b.decode(raw)
	if err != nil {
		return nil, err
	}
	return json.Marshal(out)
}

func (b *responsesBridge) decode(raw []byte) (map[string]any, error) {
	var m struct {
		Content []bridgeBlock   `json:"content"`
		Stop    string          `json:"stop_reason"`
		Usage   anthropicUsage  `json:"usage"`
		Error   json.RawMessage `json:"error"`
	}
	if len(raw) > 1<<20 || !utf8.Valid(raw) || json.Unmarshal(raw, &m) != nil || nonEmptyJSON(m.Error) || len(m.Content) > bridgeMaxParts {
		return nil, errUnsupported
	}
	status, details := bridgeStatus(m.Stop)
	usage := bridgeUsage(m.Usage)
	if status == "" || usage == nil {
		return nil, errUnsupported
	}
	var parts []map[string]any
	var size int
	visible := false
	for _, block := range m.Content {
		size += len(block.Text)
		if block.Type != "text" || len(block.Citations) != 0 || size > bridgeMaxText {
			return nil, errUnsupported
		}
		visible = visible || strings.TrimSpace(block.Text) != ""
		parts = append(parts, bridgePart(block.Text))
	}
	if !visible {
		return nil, errUnsupported
	}
	return b.response(status, details, parts, usage), nil
}

func (b *responsesBridge) frame(name string, data map[string]any) []byte {
	data["type"], data["sequence_number"] = name, b.seq
	b.seq++
	raw, _ := json.Marshal(data)
	return append(append([]byte("event: "+name+"\ndata: "), raw...), '\n', '\n')
}

func (b *responsesBridge) partFrame(name, key string, value any) []byte {
	return b.frame(name, map[string]any{"item_id": b.itemID, "output_index": 0, "content_index": len(b.parts), key: value})
}

func (b *responsesBridge) feed(line []byte) (SniffResult, [][]byte) {
	if b.done {
		return SniffNothing, nil
	}
	line = bytes.TrimSpace(line)
	if event, ok := bytes.CutPrefix(line, []byte("event:")); ok {
		if len(event) > 64 {
			return SniffFailed, nil
		}
		b.event = string(bytes.TrimSpace(event))
		return SniffActivity, nil
	}
	data, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		return SniffNothing, nil
	}
	var ev struct {
		Type    string          `json:"type"`
		Error   json.RawMessage `json:"error"`
		Index   *int            `json:"index"`
		Message struct {
			Content []bridgeBlock  `json:"content"`
			Usage   anthropicUsage `json:"usage"`
		} `json:"message"`
		Block bridgeBlock `json:"content_block"`
		Delta struct {
			Type string  `json:"type"`
			Text *string `json:"text"`
			Stop string  `json:"stop_reason"`
		} `json:"delta"`
		Usage anthropicUsage `json:"usage"`
	}
	if len(data) > 1<<20 || !utf8.Valid(data) || json.Unmarshal(data, &ev) != nil || nonEmptyJSON(ev.Error) || (b.event != "" && ev.Type != b.event) {
		return SniffFailed, nil
	}
	b.event = ""
	if ev.Type == "ping" {
		return SniffActivity, nil
	}
	if ev.Type == "message_start" {
		if b.started || len(ev.Message.Content) != 0 {
			return SniffFailed, nil
		}
		b.started, b.usage = true, ev.Message.Usage
		r := b.response("in_progress", nil, nil, nil)
		return SniffActivity, [][]byte{
			b.frame("response.created", map[string]any{"response": r}),
			b.frame("response.in_progress", map[string]any{"response": r}),
			b.frame("response.output_item.added", map[string]any{"output_index": 0, "item": b.item("in_progress", []map[string]any{})}),
		}
	}
	if !b.started {
		return SniffFailed, nil
	}
	if ev.Type == "message_delta" {
		if b.open || b.reason != "" || ev.Delta.Stop == "" || ev.Usage.Output <= 0 {
			return SniffFailed, nil
		}
		b.reason = ev.Delta.Stop
		b.usage.merge(ev.Usage)
		return SniffActivity, nil
	}
	if ev.Type == "message_stop" {
		b.done = true
		if !b.visible {
			return SniffTerminal, nil
		}
		status, details := bridgeStatus(b.reason)
		usage := bridgeUsage(b.usage)
		if b.open || status == "" || usage == nil {
			return SniffFailed, nil
		}
		return SniffComplete, [][]byte{
			b.frame("response.output_item.done", map[string]any{"output_index": 0, "item": b.item(status, b.parts)}),
			b.frame("response."+status, map[string]any{"response": b.response(status, details, b.parts, usage)}),
		}
	}
	if b.reason != "" || ev.Index == nil || *ev.Index != len(b.parts) || len(b.parts) >= bridgeMaxParts {
		return SniffFailed, nil
	}
	var frames [][]byte
	var text string
	switch ev.Type {
	case "content_block_start":
		if b.open || ev.Block.Type != "text" || len(ev.Block.Citations) != 0 {
			return SniffFailed, nil
		}
		b.open, text = true, ev.Block.Text
		frames = append(frames, b.partFrame("response.content_part.added", "part", bridgePart("")))
	case "content_block_delta":
		if !b.open || ev.Delta.Type != "text_delta" || ev.Delta.Text == nil {
			return SniffFailed, nil
		}
		text = *ev.Delta.Text
	case "content_block_stop":
		if !b.open {
			return SniffFailed, nil
		}
		text = b.text.String()
		part := bridgePart(text)
		frames = append(frames, b.partFrame("response.output_text.done", "text", text), b.partFrame("response.content_part.done", "part", part))
		b.parts = append(b.parts, part)
		b.text.Reset()
		b.open = false
		return SniffActivity, frames
	default:
		return SniffFailed, nil
	}
	if text == "" {
		return SniffActivity, frames
	}
	if len(text) > bridgeMaxText-b.size {
		return SniffFailed, nil
	}
	b.size += len(text)
	b.text.WriteString(text)
	frames = append(frames, b.partFrame("response.output_text.delta", "delta", text))
	if strings.TrimSpace(text) != "" {
		b.visible = true
		return SniffEffective, frames
	}
	return SniffActivity, frames
}
