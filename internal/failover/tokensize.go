package failover

import "encoding/json"

// estimateInputTokens approximates the request's input size in tokens. It is
// deliberately cheap — no tokenizer dependency — because it only sizes a
// timeout budget, never a bill. The heuristic (chars/4) sits in the middle of
// English (~4 chars/token) and Chinese (~1.5-2 chars/token) traffic; being
// off by 2x only shifts the window by the per-1k rate, which is a soft
// scaling knob, not a correctness boundary.
func estimateInputTokens(body []byte) int {
	var req struct {
		Messages []struct {
			Content   json.RawMessage `json:"content"`
			ToolCalls json.RawMessage `json:"tool_calls"`
		} `json:"messages"`
		System       json.RawMessage `json:"system"`
		Tools        json.RawMessage `json:"tools"`
		Instructions json.RawMessage `json:"instructions"`
		Input        json.RawMessage `json:"input"` // responses-api style, best effort
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return len(body) / 4 // unparseable: fall back to raw size
	}
	chars := len(req.System) + len(req.Tools) + len(req.Instructions)
	for _, m := range req.Messages {
		chars += contentChars(m.Content) + len(m.ToolCalls)
	}
	if len(req.Input) > 0 {
		chars += len(req.Input) // nested Responses items may contain messages and tool outputs
	}
	if chars == 0 {
		chars = len(body)
	}
	if n := chars / 4; n > 0 {
		return n
	}
	return 1 // any parseable request carries at least a token of input
}

func contentChars(raw json.RawMessage) int {
	if len(raw) == 0 {
		return 0
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return len(s)
	}
	// array of typed parts: text fields count, images count a fixed cost
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return len(raw) / 4
	}
	n := 0
	for _, p := range parts {
		n += len(p.Text)
		if p.Type == "image_url" || p.Type == "input_image" || p.Type == "image" {
			n += 3000 // cheap fixed allowance per image
		}
	}
	return n
}
