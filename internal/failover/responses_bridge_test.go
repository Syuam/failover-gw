package failover

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/Syuam/failover-gw/internal/config"
)

func TestResponsesBridgeRequest(t *testing.T) {
	up := config.Upstream{Kind: "anthropic", BaseURL: "https://example.invalid/v1", APIKey: "fake"}
	a := newResponsesBridge("public")
	body := `{"model":"public","instructions":"GROUP\nmine\n ","stream":true,"store":false,"max_output_tokens":33,"temperature":0,"input":[{"role":"user","content":"first"},{"type":"message","role":"assistant","content":"second"},{"role":"user","content":[{"type":"input_text","text":"third"}]}]}`
	req, err := a.buildRequest(context.Background(), up, "physical", []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	defer req.Body.Close()
	if req.URL.Path != "/v1/messages" || req.Header.Get("x-api-key") != "fake" || req.Header.Get("anthropic-version") == "" {
		t.Fatal("wrong Messages transport")
	}
	var m map[string]any
	if err := json.NewDecoder(req.Body).Decode(&m); err != nil {
		t.Fatal(err)
	}
	turns, _ := json.Marshal(m["messages"])
	if m["model"] != "physical" || m["temperature"] != float64(0) || m["system"] != "GROUP\nmine\n " || m["stream"] != true || m["max_tokens"] != float64(33) || len(m) != 6 || string(turns) != `[{"content":"first","role":"user"},{"content":"second","role":"assistant"},{"content":[{"text":"third","type":"text"}],"role":"user"}]` {
		t.Fatal(m)
	}
	for _, field := range []string{`"tools":[]`, `"tool_choice":"auto"`, `"reasoning":{}`, `"metadata":{}`, `"previous_response_id":"resp_1"`, `"conversation":"c"`, `"store":true`, `"background":true`, `"text":{}`, `"stream":"true"`, `"instructions":[]`, `"Instructions":"x"`, `"input":"again"`, `"temperature":1.1`, `"top_p":1,"temperature":1`, `"max_output_tokens":0`, `"truncation":"auto"`} {
		raw := `{"model":"public","input":"hi",` + field + `}`
		if req, err := a.buildRequest(context.Background(), up, "physical", []byte(raw)); req != nil || !errors.Is(err, errUnsupported) {
			t.Errorf("accepted %s", field)
		}
	}
	for _, input := range []string{`null`, `[]`, `[{"role":"system","content":"x"}]`, `[{"role":"user","content":"hi","status":"completed"}]`, `[{"role":"user","content":[{"type":"input_image","image_url":"x"}]}]`, `[{"type":"function_call_output","output":"x"}]`, `[{"role":"user","content":[{"type":"input_text","text":"hi","extra":1}]}]`} {
		if _, err := a.buildRequest(context.Background(), up, "physical", []byte(`{"model":"public","input":`+input+`}`)); !errors.Is(err, errUnsupported) {
			t.Errorf("accepted %s", input)
		}
	}
}

const bridgeCounters = `{"input_tokens":3,"cache_read_input_tokens":5,"cache_creation_input_tokens":12,"cache_creation":{"ephemeral_5m_input_tokens":4,"ephemeral_1h_input_tokens":8},"output_tokens":6}`

func checkBridgeResponse(t *testing.T, raw []byte, status string) {
	t.Helper()
	var r struct {
		Model, Status string
		Output        []struct{ Content []bridgeBlock }
		Usage         struct {
			Input   int `json:"input_tokens"`
			Output  int `json:"output_tokens"`
			Total   int `json:"total_tokens"`
			Details struct {
				Cached int `json:"cached_tokens"`
			} `json:"input_tokens_details"`
			Billing struct {
				Claude anthropicUsage `json:"claude_usage"`
			} `json:"billing_usage"`
		}
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	if r.Model != "public" || r.Status != status || len(r.Output) != 1 || len(r.Output[0].Content) != 1 || r.Output[0].Content[0].Text != "你好" {
		t.Fatalf("bad output %s", raw)
	}
	u := r.Usage
	c := u.Billing.Claude
	if u.Input != 20 || u.Output != 6 || u.Total != 26 || u.Details.Cached != 5 || c.Input != 3 || c.Read != 5 || c.Write != 12 || c.Five != 4 || c.Hour != 8 || c.Output != 6 {
		t.Fatalf("bad counters %s", raw)
	}
}

func TestResponsesBridgeBody(t *testing.T) {
	a := newResponsesBridge("public-high")
	raw := []byte(`{"model":"private","content":[{"type":"text","text":"你好"}],"stop_reason":"end_turn","usage":` + bridgeCounters + `}`)
	if !a.effectiveBody(raw) {
		t.Fatal("missing body")
	}
	out, err := a.convertBody(raw)
	if err != nil {
		t.Fatal(err)
	}
	checkBridgeResponse(t, out, "completed")
	for _, bad := range []string{"thinking", "tool_use", "redacted_thinking"} {
		if a.effectiveBody(bytes.Replace(raw, []byte(`"type":"text"`), []byte(`"type":"`+bad+`"`), 1)) {
			t.Fatal(bad)
		}
	}
}

func TestResponsesBridgeStream(t *testing.T) {
	a := newResponsesBridge("public-high")
	events := []string{
		`{"type":"message_start","message":{"model":"private","usage":` + strings.Replace(bridgeCounters, `"output_tokens":6`, `"output_tokens":1`, 1) + `}}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"你"}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"好"}}`,
		`{"type":"content_block_stop","index":0}`,
		`{"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":` + bridgeCounters + `}`,
		`{"type":"message_stop"}`,
	}
	seq := 0
	for i, event := range events {
		result, frames := a.feed([]byte("data: " + event))
		want := []SniffResult{SniffActivity, SniffActivity, SniffEffective, SniffEffective, SniffActivity, SniffActivity, SniffComplete}[i]
		if result != want {
			t.Fatalf("event %d: got %v", i, result)
		}
		for _, frame := range frames {
			name, data, ok := bytes.Cut(frame, []byte("\ndata: "))
			var got struct {
				Type     string
				Seq      int `json:"sequence_number"`
				Response json.RawMessage
			}
			if !ok || json.Unmarshal(data, &got) != nil || string(name) != "event: "+got.Type || got.Seq != seq || bytes.Contains(data, []byte("private")) {
				t.Fatalf("invalid event: %s", frame)
			}
			seq++
			if got.Type == "response.incomplete" {
				checkBridgeResponse(t, got.Response, "incomplete")
			} else if bytes.Contains(data, []byte("billing_usage")) {
				t.Fatal("early settlement")
			}
		}
	}
	if seq != 10 {
		t.Fatalf("got %d frames", seq)
	}
	if _, frames := a.feed([]byte(`data: {"type":"message_stop"}`)); len(frames) != 0 {
		t.Fatal("duplicate settlement")
	}
}

func TestResponsesBridgeBounds(t *testing.T) {
	b := newResponsesBridge("public").(*responsesBridge)
	b.started, b.open, b.size = true, true, bridgeMaxText-1
	result, frames := b.feed([]byte(`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"xx"}}`))
	if result != SniffFailed || len(frames) != 0 || b.text.Len() != 0 {
		t.Fatal("text cap not enforced")
	}
	for _, event := range []string{`{"type":"error"}`, `{"type":"message_stop"}`, `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"x"}}`} {
		if result, _ := newResponsesBridge("public").feed([]byte("data: " + event)); result != SniffFailed {
			t.Error(event)
		}
	}
}
