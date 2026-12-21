package failover

import (
	"bytes"
	"encoding/json"
	"strings"
)

type anthropicBlock struct {
	Type     string          `json:"type"`
	Text     string          `json:"text"`
	Thinking string          `json:"thinking"`
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input"`
}

func (b anthropicBlock) call(arguments string) map[string]any {
	return map[string]any{"type": "function", "id": b.ID, "function": map[string]string{"name": b.Name, "arguments": arguments}}
}

type anthropicStreamTool struct {
	index   int
	hasArgs bool
}

type anthropicEvent struct {
	Type    string `json:"type"`
	Index   int    `json:"index"`
	Message struct {
		Usage anthropicUsage `json:"usage"`
	} `json:"message"`
	Block anthropicBlock `json:"content_block"`
	Delta struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		Thinking string `json:"thinking"`
		JSON     string `json:"partial_json"`
		Reason   string `json:"stop_reason"`
	} `json:"delta"`
	Usage anthropicUsage `json:"usage"`
	Error struct {
		Type string `json:"type"`
	} `json:"error"`
}

func anthropicStreamError(kind string) (SniffResult, [][]byte) {
	frame, _ := json.Marshal(map[string]any{"error": map[string]string{"message": "upstream stream error", "type": kind}})
	return SniffFailed, [][]byte{append(append([]byte("data: "), frame...), '\n', '\n')}
}

func (a *anthropicAdapter) toolChunk(call map[string]any) []byte {
	return a.chunk(map[string]any{"tool_calls": []any{call}}, nil)
}

func (a *anthropicAdapter) argumentsChunk(index int, args string) []byte {
	return a.toolChunk(map[string]any{"index": index, "function": map[string]string{"arguments": args}})
}

func (a *anthropicAdapter) convertEvent(payload []byte, event string) (SniffResult, [][]byte) {
	var ev anthropicEvent
	if json.Unmarshal(payload, &ev) != nil {
		return anthropicStreamError("invalid_stream")
	}
	if ev.Type != "" {
		event = ev.Type
	}
	switch event {
	case "message_start":
		a.usage.merge(ev.Message.Usage)
		return SniffActivity, [][]byte{a.chunk(map[string]any{"role": "assistant"}, nil)}
	case "content_block_start":
		b := ev.Block
		if b.Type == "thinking" && strings.TrimSpace(b.Thinking) != "" {
			return SniffEffective, [][]byte{a.chunk(map[string]any{"reasoning_content": b.Thinking}, nil)}
		}
		if b.Type == "text" && b.Text != "" {
			return SniffEffective, [][]byte{a.chunk(map[string]any{"content": b.Text}, nil)}
		}
		if b.Type != "tool_use" {
			return SniffActivity, nil
		}
		if b.ID == "" || b.Name == "" || ev.Index < 0 || a.tools[ev.Index] != nil {
			return anthropicStreamError("invalid_tool")
		}
		if a.tools == nil {
			a.tools = make(map[int]*anthropicStreamTool)
		}
		// Messages indices include thinking and text; Chat tool indices do not.
		t := &anthropicStreamTool{index: a.nextTool}
		a.nextTool++
		a.tools[ev.Index] = t
		args := ""
		if len(b.Input) > 0 {
			if !anthropicObject(b.Input) {
				return anthropicStreamError("invalid_tool_input")
			}
			if len(bytes.TrimSpace(b.Input[1:len(b.Input)-1])) > 0 {
				args = string(b.Input)
				t.hasArgs = true
			}
		}
		call := b.call(args)
		call["index"] = t.index
		return SniffEffective, [][]byte{a.toolChunk(call)}
	case "content_block_delta":
		switch ev.Delta.Type {
		case "thinking_delta":
			if strings.TrimSpace(ev.Delta.Thinking) != "" {
				return SniffEffective, [][]byte{a.chunk(map[string]any{"reasoning_content": ev.Delta.Thinking}, nil)}
			}
		case "text_delta":
			if ev.Delta.Text != "" {
				return SniffEffective, [][]byte{a.chunk(map[string]any{"content": ev.Delta.Text}, nil)}
			}
		case "input_json_delta":
			t := a.tools[ev.Index]
			if t == nil {
				return anthropicStreamError("unknown_tool")
			}
			if ev.Delta.JSON != "" {
				t.hasArgs = true
				return SniffEffective, [][]byte{a.argumentsChunk(t.index, ev.Delta.JSON)}
			}
		}
		return SniffActivity, nil
	case "content_block_stop":
		if t := a.tools[ev.Index]; t != nil {
			delete(a.tools, ev.Index)
			if !t.hasArgs {
				return SniffEffective, [][]byte{a.argumentsChunk(t.index, "{}")}
			}
		}
		return SniffActivity, nil
	case "message_delta":
		a.usage.merge(ev.Usage)
		if a.sentFinish || ev.Delta.Reason == "" {
			return SniffActivity, nil
		}
		a.sentFinish = true
		return SniffActivity, [][]byte{a.chunk(map[string]any{}, anthropicStopReason(ev.Delta.Reason))}
	case "message_stop":
		if a.sentDone {
			return SniffTerminal, nil
		}
		a.sentDone = true
		a.usage.merge(ev.Usage)
		var frames [][]byte
		if !a.sentFinish {
			reason := "stop"
			if a.nextTool > 0 {
				reason = "tool_calls"
			}
			frames = append(frames, a.chunk(map[string]any{}, reason))
		}
		if usage := a.usage.openAI(); usage != nil {
			data, _ := json.Marshal(map[string]any{"id": a.id, "created": a.created, "object": "chat.completion.chunk", "model": a.model, "choices": []any{}, "usage": usage})
			frames = append(frames, append(append([]byte("data: "), data...), '\n', '\n'))
		}
		return SniffTerminal, append(frames, []byte("data: [DONE]\n\n"))
	case "error":
		return anthropicStreamError(ev.Error.Type)
	}
	return SniffNothing, nil
}
