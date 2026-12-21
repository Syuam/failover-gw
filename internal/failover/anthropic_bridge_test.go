package failover

import (
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/Syuam/failover-gw/internal/config"
)

func TestAnthropicOutputOptions(t *testing.T) {
	for _, tc := range []struct {
		name, extra, target, wantThinking, wantOutput string
	}{
		{"schema and effort", `"reasoning_effort":"high","response_format":{"type":"json_schema","json_schema":{"name":"answer","strict":true,"schema":{"type":"object","properties":{"n":{"type":"integer","enum":[9007199254740993]}},"required":["n"],"additionalProperties":false}}}`, "m", `{"type":"adaptive"}`, `{"effort":"high","format":{"schema":{"type":"object","properties":{"n":{"type":"integer","enum":[9007199254740993]}},"required":["n"],"additionalProperties":false},"type":"json_schema"}}`},
		{"manual overrides supplier default", `"thinking":{"type":"enabled","budget_tokens":2048,"display":"omitted"}`, "m-high", `{"type":"enabled","budget_tokens":2048,"display":"omitted"}`, ""},
		{"disabled", `"thinking":{"type":"disabled"},"response_format":{"type":"text"}`, "m-high", `{"type":"disabled"}`, ""},
		{"native options merged", `"output_config":{"effort":"low"},"thinking":{"type":"adaptive"},"response_format":{"type":"json_schema","json_schema":{"name":"x","description":"answer","schema":{"type":"string"}}}`, "m", `{"type":"adaptive"}`, `{"effort":"low","format":{"schema":{"description":"answer","type":"string"},"type":"json_schema"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAnthropicAdapter()
			a.beta, a.version = "one,two", "test-version"
			body := `{"messages":[{"role":"user","content":"hi"}],"max_tokens":4096,` + tc.extra + `}`
			req, err := a.buildRequest(t.Context(), config.Upstream{BaseURL: "https://example.invalid/v1"}, tc.target, []byte(body))
			if err != nil {
				t.Fatal(err)
			}
			defer req.Body.Close()
			if req.Header.Get("Anthropic-Beta") != a.beta || req.Header.Get("Anthropic-Version") != a.version {
				t.Fatal(req.Header)
			}
			var m map[string]json.RawMessage
			if err := json.NewDecoder(req.Body).Decode(&m); err != nil {
				t.Fatal(err)
			}
			if string(m["thinking"]) != tc.wantThinking || string(m["output_config"]) != tc.wantOutput || m["response_format"] != nil {
				t.Fatalf("thinking=%s output_config=%s response_format=%s", m["thinking"], m["output_config"], m["response_format"])
			}
		})
	}
}

func TestAnthropicUnsupportedOutput(t *testing.T) {
	for _, extra := range []string{
		`"response_format":{"type":"json_object"}`,
		`"response_format":{"type":"json_schema","json_schema":{"name":"missing"}}`,
		`"response_format":{"type":"json_schema","json_schema":{"schema":[]}}`,
		`"response_format":{"type":"json_schema","json_schema":{"schema":{"type":"string"},"strict":false}}`,
		`"response_format":{"type":"text"},"output_config":{"format":{}}`,
		`"thinking":{"type":"enabled","budget_tokens":4096}`,
		`"thinking":{"type":"enabled","budget_tokens":1024},"reasoning_effort":"medium"`,
		`"thinking":{"type":"adaptive","budget_tokens":2048}`,
		`"thinking":{"type":"disabled"},"model":"m-high"`,
		`"output_config":{"effort":"low"},"reasoning_effort":"high"`,
	} {
		body := `{"messages":[{"role":"user","content":"hi"}],"max_tokens":4096,` + extra + `}`
		req, err := newAnthropicAdapter().buildRequest(t.Context(), config.Upstream{}, "m", []byte(body))
		if req != nil || !errors.Is(err, errUnsupported) {
			t.Errorf("%s: unexpected request or error: %v", extra, err)
		}
	}
}

func TestAnthropicToolRoundTripRequest(t *testing.T) {
	body := `{"model":"m-high","messages":[{"role":"system","content":"PR"},{"role":"developer","content":[{"type":"text","text":"client"}]},{"role":"user","content":[{"type":"text","text":"photo"},{"type":"image_url","image_url":{"url":"data:image/png;base64,WA=="}},{"type":"image_url","image_url":{"url":"https://example.invalid/demo.jpg"}}]},{"role":"assistant","content":null,"tool_calls":[{"id":"a","type":"function","function":{"name":"f","arguments":"{\"q\":9007199254740993}"}},{"id":"b","type":"function","function":{"name":"g","arguments":"{}"}}]},{"role":"tool","tool_call_id":"a","content":"done"},{"role":"tool","tool_call_id":"b","content":[{"type":"image_url","image_url":{"url":"data:image/webp;base64,WA=="}}]}],"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}},{"type":"function","function":{"name":"g"},"cache_control":{"type":"ephemeral","ttl":"1h"}}],"tool_choice":"auto","parallel_tool_calls":false,"max_completion_tokens":55}`
	req, err := newAnthropicAdapter().buildRequest(t.Context(), config.Upstream{BaseURL: "https://example.invalid/v1"}, "claude", []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	defer req.Body.Close()
	data, _ := io.ReadAll(req.Body)
	var want, got any
	expected := `{"model":"claude","system":"PR\n\nclient","thinking":{"type":"adaptive"},"output_config":{"effort":"high"},"max_tokens":55,"stream":false,"messages":[{"role":"user","content":[{"type":"text","text":"photo"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"WA=="}},{"type":"image","source":{"type":"url","url":"https://example.invalid/demo.jpg"}}]},{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"f","input":{"q":9007199254740993}},{"type":"tool_use","id":"b","name":"g","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"done"},{"type":"tool_result","tool_use_id":"b","content":[{"type":"image","source":{"type":"base64","media_type":"image/webp","data":"WA=="}}]}]}],"tools":[{"name":"f","input_schema":{"type":"object"}},{"name":"g","input_schema":{"type":"object","properties":{}},"cache_control":{"type":"ephemeral","ttl":"1h"}}],"tool_choice":{"type":"auto","disable_parallel_tool_use":true}}`
	if json.Unmarshal([]byte(expected), &want) != nil || json.Unmarshal(data, &got) != nil || !reflect.DeepEqual(want, got) || !strings.Contains(string(data), "9007199254740993") {
		t.Fatalf("request: %s", data)
	}
}

func TestAnthropicToolChoiceAndBadInputs(t *testing.T) {
	for choice, want := range map[string]string{`"none"`: `{"type":"none"}`, `"required"`: `{"type":"any"}`, `{"type":"function","function":{"name":"f"}}`: `{"name":"f","type":"tool"}`} {
		p := map[string]any{}
		err := anthropicTools(p, openAIChatRequest{Tools: []json.RawMessage{json.RawMessage(`{"type":"function","function":{"name":"f"}}`)}, ToolChoice: json.RawMessage(choice)})
		got, _ := json.Marshal(p["tool_choice"])
		if err != nil || string(got) != want {
			t.Errorf("choice: %s %v", got, err)
		}
	}
	for _, m := range []string{`{"role":"tool","content":"x"}`, `{"role":"assistant","tool_calls":[{"type":"function","id":"a","function":{"name":"x","arguments":"[]"}}]}`, `{"role":"user","content":[{"type":"image_url","image_url":{"url":"file:///x"}}]}`} {
		_, err := newAnthropicAdapter().buildRequest(t.Context(), config.Upstream{}, "m", []byte(`{"messages":[`+m+`]}`))
		if !errors.Is(err, errUnsupported) {
			t.Fatalf("%s => %v", m, err)
		}
	}
}

const anthUsageFixture = `"input_tokens":3,"cache_read_input_tokens":5,"cache_creation_input_tokens":12,"cache_creation":{"ephemeral_5m_input_tokens":4,"ephemeral_1h_input_tokens":8}`

func TestAnthropicStreamAndNonstreamParity(t *testing.T) {
	a := newAnthropicAdapter()
	raw := []byte(`{"content":[{"type":"tool_use","id":"a","name":"f","input":{"q":1}},{"type":"tool_use","id":"b","name":"g","input":{}}],"stop_reason":"tool_use","usage":{` + anthUsageFixture + `,"output_tokens":6}}`)
	if !a.effectiveBody(raw) || a.effectiveBody([]byte(`{"content":[{"type":"tool_use"}]}`)) {
		t.Fatal("tool detection")
	}
	data, err := a.convertBody(raw)
	if err != nil {
		t.Fatal(err)
	}
	var full struct {
		Usage   map[string]any
		Choices []struct {
			Message struct {
				Calls []anthropicFunction `json:"tool_calls"`
			}
			Finish string `json:"finish_reason"`
		}
	}
	if json.Unmarshal(data, &full) != nil || len(full.Choices) != 1 || full.Choices[0].Finish != "tool_calls" || len(full.Choices[0].Message.Calls) != 2 {
		t.Fatal(string(data))
	}
	var want map[string]any
	if err = json.Unmarshal([]byte(`{"usage_semantic":"openai","usage_source":"anthropic","prompt_tokens":20,"input_tokens":20,"completion_tokens":6,"output_tokens":6,"total_tokens":26,"prompt_tokens_details":{"cached_tokens":5,"cached_creation_tokens":12,"cache_creation_input_tokens":12,"cache_write_tokens":12},"completion_tokens_details":{"reasoning_tokens":0},"claude_cache_creation_5_m_tokens":4,"claude_cache_creation_1_h_tokens":8,"billing_usage":{"source":"claude_messages","semantic":"anthropic","claude_usage":{`+anthUsageFixture+`,"output_tokens":6,"claude_cache_creation_5_m_tokens":4,"claude_cache_creation_1_h_tokens":8}}}`), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(full.Usage, want) {
		t.Fatal(string(data))
	}
	var frames [][]byte
	for _, payload := range []string{
		`{"type":"message_start","message":{"usage":{` + anthUsageFixture + `,"output_tokens":1}}}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"thinking"}}`,
		`{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"a","name":"f","input":{}}}`,
		`{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"q\":"}}`,
		`{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"1}"}}`,
		`{"type":"content_block_stop","index":2}`,
		`{"type":"content_block_start","index":3,"content_block":{"type":"tool_use","id":"b","name":"g","input":{}}}`,
		`{"type":"content_block_stop","index":3}`,
		`{"type":"message_delta","usage":{"output_tokens":3}}`,
		`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":6,"input_tokens":0}}`,
		`{"type":"message_stop"}`, `{"type":"message_stop"}`} {
		_, out := a.feed([]byte("data: " + payload))
		frames = append(frames, out...)
	}
	if len(frames) != 9 || string(frames[8]) != "data: [DONE]\n\n" {
		t.Fatalf("frames %q", frames)
	}
	var args [2]string
	for i, frame := range frames[:8] {
		var chunk struct {
			Usage   map[string]any
			Choices []struct {
				Finish string `json:"finish_reason"`
				Delta  struct {
					Calls []struct {
						Index int
						anthropicFunction
					} `json:"tool_calls"`
				}
			}
		}
		if err = json.Unmarshal(frame[6:], &chunk); err != nil {
			t.Fatal(err)
		}
		if i == 7 {
			if len(chunk.Choices) != 0 || !reflect.DeepEqual(chunk.Usage, want) {
				t.Fatal(string(frame))
			}
			continue
		}
		if len(chunk.Choices) != 1 || chunk.Usage != nil || i == 6 && chunk.Choices[0].Finish != "tool_calls" {
			t.Fatal(string(frame))
		}
		for _, call := range chunk.Choices[0].Delta.Calls {
			expected := full.Choices[0].Message.Calls[call.Index]
			if call.ID != "" && (expected.ID != call.ID || expected.Function.Name != call.Function.Name) {
				t.Fatal(string(frame))
			}
			args[call.Index] += call.Function.Arguments
		}
	}
	if args != [2]string{`{"q":1}`, `{}`} {
		t.Fatal(args)
	}
}

func TestAnthropicUsageBoundsAndErrors(t *testing.T) {
	for _, u := range []anthropicUsage{{Input: -1}, {Input: 1<<31 - 1, Output: 1}, {}} {
		if u.openAI() != nil {
			t.Fatal(u)
		}
	}
	for _, u := range []anthropicUsage{{Write: 9}, {Split: &anthropicCache{Five: 5, Hour: 4}}, {Write: 9, Split: &anthropicCache{Hour: 4}}} {
		got := u.openAI()
		if got["prompt_tokens"] != int64(9) || got["claude_cache_creation_5_m_tokens"].(int32)+got["claude_cache_creation_1_h_tokens"].(int32) != 9 {
			t.Fatal(got)
		}
	}
	result, frames := newAnthropicAdapter().feed([]byte(`data: {"type":"error","error":{"type":"overloaded_error","message":"secret"}}`))
	if result != SniffFailed || len(frames) != 1 || strings.Contains(string(frames[0]), "secret") {
		t.Fatal(result, frames)
	}
}
