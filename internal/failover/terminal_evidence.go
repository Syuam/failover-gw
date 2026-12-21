package failover

import (
	"bytes"
	"encoding/json"
	"strings"
)

// Only fixed categories and aggregate counts. Do not retain raw upstream strings.
type terminalEvidence struct {
	Event, Declared, Status, Stop                                string
	Mismatch, Error, Parsed                                      bool
	ReasoningItems, Messages, Compactions, Tools, Other, Content int
	Input, Output, Reasoning, MaxOutput                          int
}

func evidenceTag(v string) string {
	switch v {
	case "":
		return "unset"
	case "response.completed", "response.incomplete", "response.failed", "response.cancelled", "response.output_item.done", "response.output_item.added", "response.output_text.done", "response.created", "response.in_progress", "response.output_text.delta", "response.error", "error", "ping", "done", "message", "message_stop", "content_block_delta", "completed", "incomplete", "failed", "cancelled", "max_output_tokens", "content_filter", "context_length_exceeded", "max_tokens", "server_error", "safety", "end_turn", "stop", "response.compaction.done", "response.compaction.added":
		return v
	}
	if strings.HasPrefix(v, "response.") {
		return "response_other"
	}
	if strings.HasPrefix(v, "codex.") {
		return "codex_other"
	}
	return "other"
}
func inspectTerminal(line []byte, declared string) terminalEvidence {
	d := terminalEvidence{Declared: evidenceTag(declared)}
	if len(line) > 1<<20 {
		d.Event = "oversize"
		return d
	}
	var f struct {
		Type     string
		Error    json.RawMessage
		Response struct {
			Status     string
			Error      json.RawMessage
			Incomplete struct{ Reason string } `json:"incomplete_details"`
			Max        int                     `json:"max_output_tokens"`
			Output     []struct {
				Type    string
				Content []json.RawMessage
			}
			Usage struct {
				Input   int `json:"input_tokens"`
				Output  int `json:"output_tokens"`
				Details struct {
					Reasoning int `json:"reasoning_tokens"`
				} `json:"output_tokens_details"`
			}
		}
	}
	if json.Unmarshal(bytes.TrimPrefix(bytes.TrimSpace(line), []byte("data:")), &f) != nil {
		d.Event = "unparsed"
		return d
	}
	r := f.Response
	d.Parsed = true
	d.Event = evidenceTag(f.Type)
	d.Mismatch = declared != "" && f.Type != "" && declared != f.Type
	d.Status = evidenceTag(r.Status)
	d.Stop = evidenceTag(r.Incomplete.Reason)
	d.Error = nonEmptyJSON(f.Error) || nonEmptyJSON(r.Error)
	d.Input = r.Usage.Input
	d.Output = r.Usage.Output
	d.Reasoning = r.Usage.Details.Reasoning
	d.MaxOutput = r.Max
	for _, it := range r.Output {
		d.Content += len(it.Content)
		switch it.Type {
		case "reasoning":
			d.ReasoningItems++
		case "message":
			d.Messages++
		case "compaction", "compaction_summary":
			d.Compactions++
		case "function_call", "custom_tool_call", "web_search_call", "computer_call", "tool_search_call", "local_shell_call", "mcp_call", "apply_patch_call", "shell_call":
			d.Tools++
		default:
			d.Other++
		}
	}
	return d
}
