package failover

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
)

type anthropicMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

type anthropicPart map[string]any

type anthropicFunction struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
		Arguments   string          `json:"arguments"`
		Strict      *bool           `json:"strict"`
	} `json:"function"`
	CacheControl json.RawMessage `json:"cache_control"`
}

func anthropicObject(raw []byte) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 0 && raw[0] == '{' && json.Valid(raw)
}

// Keep the client's schema intact, including numeric literals. Messages can
// constrain a declared schema, but cannot guarantee an arbitrary json_object:
// a schema with no properties and additionalProperties:false only yields {}.
func anthropicFormat(out map[string]json.RawMessage, raw json.RawMessage) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if _, exists := out["format"]; exists {
		return fmt.Errorf("%w: conflicting output formats", errUnsupported)
	}
	var f struct {
		Type       string `json:"type"`
		JSONSchema *struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Strict      *bool           `json:"strict"`
			Schema      json.RawMessage `json:"schema"`
		} `json:"json_schema"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&f) != nil {
		return fmt.Errorf("%w: invalid response_format", errUnsupported)
	}
	if f.Type == "text" && f.JSONSchema == nil {
		return nil
	}
	if f.Type != "json_schema" || f.JSONSchema == nil || !anthropicObject(f.JSONSchema.Schema) {
		return fmt.Errorf("%w: Messages requires an explicit JSON schema", errUnsupported)
	}
	// Messages always constrains schema output. OpenAI's format name labels
	// the envelope, not a property of the JSON result.
	if f.JSONSchema.Strict != nil && !*f.JSONSchema.Strict {
		return fmt.Errorf("%w: Messages has no non-strict JSON schema mode", errUnsupported)
	}
	schema := f.JSONSchema.Schema
	if description := f.JSONSchema.Description; description != "" {
		var fields map[string]json.RawMessage
		if json.Unmarshal(schema, &fields) != nil {
			return errUnsupported
		}
		if old, ok := fields["description"]; ok {
			var text string
			if json.Unmarshal(old, &text) != nil || text != description {
				return fmt.Errorf("%w: conflicting schema descriptions", errUnsupported)
			}
		} else {
			fields["description"], _ = json.Marshal(description)
			schema, _ = json.Marshal(fields)
		}
	}
	out["format"], _ = json.Marshal(anthropicPart{"type": "json_schema", "schema": schema})
	return nil
}

func anthropicOutput(payload map[string]any, in openAIChatRequest, effort string, maxTokens int) error {
	out := make(map[string]json.RawMessage)
	if len(in.OutputConfig) != 0 && (json.Unmarshal(in.OutputConfig, &out) != nil || out == nil) {
		return fmt.Errorf("%w: invalid output_config", errUnsupported)
	}
	if err := anthropicFormat(out, in.ResponseFormat); err != nil {
		return err
	}
	// An upstream model suffix is a default, not a user instruction. Do not
	// turn a supplied manual budget into adaptive thinking on a later hop.
	_, suffix := splitEffort(in.Model)
	if suffix == "" && in.Effort == "" && (len(in.Thinking) != 0 || out["effort"] != nil) {
		effort = ""
	}
	if effort == "minimal" {
		effort = "low"
	}
	if len(in.Thinking) != 0 {
		var thinking struct {
			Type   string          `json:"type"`
			Budget json.RawMessage `json:"budget_tokens"`
		}
		if json.Unmarshal(in.Thinking, &thinking) != nil {
			return fmt.Errorf("%w: invalid thinking", errUnsupported)
		}
		switch thinking.Type {
		case "enabled":
			var budget int
			if json.Unmarshal(thinking.Budget, &budget) != nil || budget < 1024 || budget >= maxTokens || effort != "" {
				return fmt.Errorf("%w: invalid or conflicting thinking budget", errUnsupported)
			}
		case "adaptive", "disabled":
			if len(thinking.Budget) != 0 || effort != "" && (effort == "none") != (thinking.Type == "disabled") {
				return fmt.Errorf("%w: conflicting thinking options", errUnsupported)
			}
		default:
			return fmt.Errorf("%w: invalid thinking type", errUnsupported)
		}
		payload["thinking"] = in.Thinking
	} else if effort == "none" {
		payload["thinking"] = map[string]string{"type": "disabled"}
	} else if effort != "" {
		payload["thinking"] = map[string]string{"type": "adaptive"}
	}
	if effort != "" {
		if v, ok := out["effort"]; ok {
			var old string
			if effort == "none" || json.Unmarshal(v, &old) != nil || old != effort {
				return fmt.Errorf("%w: conflicting effort", errUnsupported)
			}
		}
		if effort != "none" {
			out["effort"], _ = json.Marshal(effort)
		}
	}
	if len(out) > 0 {
		payload["output_config"] = out
	}
	return nil
}

func anthropicTools(payload map[string]any, in openAIChatRequest) error {
	var tools []anthropicPart
	for _, raw := range in.Tools {
		var t anthropicFunction
		if json.Unmarshal(raw, &t) != nil || t.Type != "function" || t.Function.Name == "" {
			return fmt.Errorf("%w: invalid function tool", errUnsupported)
		}
		f := t.Function
		if len(f.Parameters) == 0 {
			f.Parameters = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		if !anthropicObject(f.Parameters) {
			return fmt.Errorf("%w: function parameters must be an object", errUnsupported)
		}
		tool := anthropicPart{"name": f.Name, "input_schema": f.Parameters}
		if f.Description != "" {
			tool["description"] = f.Description
		}
		if f.Strict != nil {
			tool["strict"] = *f.Strict
		}
		if len(t.CacheControl) > 0 {
			tool["cache_control"] = t.CacheControl
		}
		tools = append(tools, tool)
	}
	if len(tools) > 0 {
		payload["tools"] = tools
	}
	choice := anthropicPart{}
	switch string(in.ToolChoice) {
	case "", "null":
		if in.Parallel == nil || *in.Parallel || len(tools) == 0 {
			return nil
		}
		choice["type"] = "auto"
	case `"auto"`:
		if len(tools) == 0 {
			return nil
		}
		choice["type"] = "auto"
	case `"none"`:
		if len(tools) == 0 {
			return nil
		}
		choice["type"] = "none"
	case `"required"`:
		choice["type"] = "any"
	default:
		var c anthropicFunction
		if json.Unmarshal(in.ToolChoice, &c) != nil || c.Type != "function" || c.Function.Name == "" {
			return fmt.Errorf("%w: invalid tool_choice", errUnsupported)
		}
		choice["type"] = "tool"
		choice["name"] = c.Function.Name
	}
	if len(tools) == 0 {
		return fmt.Errorf("%w: tool_choice requires tools", errUnsupported)
	}
	if in.Parallel != nil && !*in.Parallel && choice["type"] != "none" {
		choice["disable_parallel_tool_use"] = true
	}
	payload["tool_choice"] = choice
	return nil
}

func anthropicImage(raw json.RawMessage) (anthropicPart, error) {
	var image struct {
		URL string `json:"url"`
	}
	if json.Unmarshal(raw, &image) != nil {
		_ = json.Unmarshal(raw, &image.URL)
	}
	if data, ok := strings.CutPrefix(image.URL, "data:"); ok {
		mime, b64, found := strings.Cut(data, ";base64,")
		if found && b64 != "" {
			switch mime {
			case "image/png", "image/jpeg", "image/gif", "image/webp":
				return anthropicPart{"type": "base64", "media_type": mime, "data": b64}, nil
			}
		}
	} else if u, err := url.Parse(image.URL); err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Hostname() != "" && u.User == nil {
		// Forward the URL, never load client-controlled resources here.
		return anthropicPart{"type": "url", "url": image.URL}, nil
	}
	return nil, fmt.Errorf("%w: invalid image_url", errUnsupported)
}

func anthropicParts(m openAIMessage) ([]anthropicPart, error) {
	var blocks []anthropicPart
	var text string
	if len(m.Content) == 0 || json.Unmarshal(m.Content, &text) == nil {
		if text != "" {
			blocks = append(blocks, anthropicPart{"type": "text", "text": text})
		}
	} else {
		var parts []struct {
			Type  string          `json:"type"`
			Text  string          `json:"text"`
			Image json.RawMessage `json:"image_url"`
			Cache json.RawMessage `json:"cache_control"`
		}
		if json.Unmarshal(m.Content, &parts) != nil {
			return nil, fmt.Errorf("%w: invalid content", errUnsupported)
		}
		for _, part := range parts {
			var block anthropicPart
			switch part.Type {
			case "text":
				if part.Text == "" {
					continue
				}
				block = anthropicPart{"type": "text", "text": part.Text}
			case "image_url":
				if m.Role != "user" && m.Role != "tool" {
					return nil, fmt.Errorf("%w: image role", errUnsupported)
				}
				source, err := anthropicImage(part.Image)
				if err != nil {
					return nil, err
				}
				block = anthropicPart{"type": "image", "source": source}
			default:
				return nil, fmt.Errorf("%w: unsupported content type", errUnsupported)
			}
			if len(part.Cache) > 0 {
				block["cache_control"] = part.Cache
			}
			blocks = append(blocks, block)
		}
	}
	for _, raw := range m.ToolCalls {
		var call anthropicFunction
		if m.Role != "assistant" || json.Unmarshal(raw, &call) != nil || call.Type != "function" || call.Function.Name == "" || call.ID == "" {
			return nil, fmt.Errorf("%w: invalid tool call", errUnsupported)
		}
		args := json.RawMessage(call.Function.Arguments)
		if len(args) == 0 {
			args = json.RawMessage(`{}`)
		}
		if !anthropicObject(args) {
			return nil, fmt.Errorf("%w: invalid tool arguments", errUnsupported)
		}
		blocks = append(blocks, anthropicPart{"type": "tool_use", "id": call.ID, "name": call.Function.Name, "input": args})
	}
	return blocks, nil
}

func anthropicContent(parts []anthropicPart) any {
	if len(parts) == 0 {
		return ""
	}
	if len(parts) == 1 && parts[0]["type"] == "text" && parts[0]["cache_control"] == nil {
		return parts[0]["text"]
	}
	return parts
}

func anthropicMessages(input []openAIMessage) ([]anthropicMessage, any, error) {
	var messages []anthropicMessage
	var system []anthropicPart
	var results []anthropicPart
	for _, m := range input {
		parts, err := anthropicParts(m)
		if err != nil {
			return nil, nil, err
		}
		switch m.Role {
		case "developer", "system":
			if len(system) > 0 && len(parts) > 0 {
				system = append(system, anthropicPart{"type": "text", "text": "\n\n"})
			}
			system = append(system, parts...)
		case "tool":
			if m.ToolCallID == "" {
				return nil, nil, fmt.Errorf("%w: tool_call_id required", errUnsupported)
			}
			if len(results) == 0 {
				messages = append(messages, anthropicMessage{Role: "user"})
			}
			results = append(results, anthropicPart{"type": "tool_result", "tool_use_id": m.ToolCallID, "content": anthropicContent(parts)})
			messages[len(messages)-1].Content = results
		case "user", "assistant":
			results = nil
			messages = append(messages, anthropicMessage{Role: m.Role, Content: anthropicContent(parts)})
		default:
			return nil, nil, fmt.Errorf("%w: unsupported message role", errUnsupported)
		}
	}
	if len(messages) == 0 {
		return nil, nil, fmt.Errorf("%w: no user/assistant messages", errUnsupported)
	}
	if len(system) == 0 {
		return messages, nil, nil
	}
	var text strings.Builder
	for _, part := range system {
		if part["cache_control"] != nil {
			return messages, system, nil
		}
		text.WriteString(part["text"].(string))
	}
	return messages, text.String(), nil
}
