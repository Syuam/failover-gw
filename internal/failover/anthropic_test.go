package failover

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/metrics"
)

func TestAnthropicBuildRequest(t *testing.T) {
	ad := newAnthropicAdapter()
	up := config.Upstream{Name: "a", Kind: "anthropic", BaseURL: "https://x.example/v1", APIKey: "k"}
	body := `{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hi"}],"max_tokens":123,"temperature":0.2,"stop":["END"],"stream":true}`
	req, err := ad.buildRequest(context.Background(), up, "claude-x", []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if req.URL.String() != "https://x.example/v1/messages" {
		t.Fatalf("url = %s", req.URL)
	}
	if req.Header.Get("x-api-key") != "k" || req.Header.Get("anthropic-version") != anthropicVersion {
		t.Fatalf("headers = %v", req.Header)
	}
	raw, _ := io.ReadAll(req.Body)
	var got struct {
		Model         string   `json:"model"`
		MaxTokens     int      `json:"max_tokens"`
		System        string   `json:"system"`
		Stream        bool     `json:"stream"`
		StopSequences []string `json:"stop_sequences"`
		Messages      []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.Model != "claude-x" || got.MaxTokens != 123 || got.System != "sys" || !got.Stream {
		t.Fatalf("payload = %s", raw)
	}
	if len(got.StopSequences) != 1 || got.StopSequences[0] != "END" {
		t.Fatalf("stop_sequences = %v", got.StopSequences)
	}
	if len(got.Messages) != 1 || got.Messages[0].Role != "user" || got.Messages[0].Content != "hi" {
		t.Fatalf("messages = %+v", got.Messages)
	}
}

func TestAnthropicRejectsUnsupportedTools(t *testing.T) {
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
	}))
	defer up.Close()

	cfg := &config.Config{
		Window:          config.Duration(time.Second),
		NonStreamWindow: config.Duration(time.Second),
		OrderTimeout:    config.Duration(time.Second),
		CooldownBase:    config.Duration(50 * time.Millisecond),
		CooldownMax:     config.Duration(100 * time.Millisecond),
		Upstreams:       []config.Upstream{{Name: "a", Kind: "anthropic", BaseURL: up.URL}},
		Models:          map[string][]config.Target{"m": {{Upstream: "a", Model: "m"}}},
	}
	eng := NewEngine(cfg, &http.Client{}, NewHealth(time.Second, time.Second, time.Minute), metrics.New(), nil)

	body := `{"model":"m","stream":true,"tools":[{"type":"custom","custom":{"name":"x"}}],"messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	eng.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %s)", rec.Code, rec.Body.String())
	}
	if calls.Load() != 0 {
		t.Fatalf("upstream calls = %d, want 0", calls.Load())
	}
}

const anthropicStream = `event: message_start
data: {"type":"message_start","message":{"id":"msg_1","model":"claude-x","usage":{"input_tokens":5,"output_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}

event: message_stop
data: {"type":"message_stop"}

`

func TestAnthropicStreamConversion(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, anthropicStream)
	}))
	defer up.Close()

	cfg := &config.Config{
		Window:          config.Duration(2 * time.Second),
		NonStreamWindow: config.Duration(2 * time.Second),
		OrderTimeout:    config.Duration(5 * time.Second),
		CooldownBase:    config.Duration(50 * time.Millisecond),
		CooldownMax:     config.Duration(100 * time.Millisecond),
		Upstreams:       []config.Upstream{{Name: "a", Kind: "anthropic", BaseURL: up.URL}},
		Models:          map[string][]config.Target{"m": {{Upstream: "a", Model: "m-up"}}},
	}
	eng := NewEngine(cfg, &http.Client{}, NewHealth(time.Second, time.Second, time.Minute), metrics.New(), nil)

	body := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	eng.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))

	out := rec.Body.String()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rec.Code, out)
	}
	for _, want := range []string{`"content":"hello"`, `"finish_reason":"stop"`, "data: [DONE]"} {
		if !strings.Contains(out, want) {
			t.Fatalf("body missing %q:\n%s", want, out)
		}
	}
	if rec.Header().Get("X-Failover-Upstream") != "" {
		t.Fatalf("upstream header = %q", rec.Header().Get("X-Failover-Upstream"))
	}
}

func TestAnthropicNonStreamConversion(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"content":[{"type":"text","text":"hey"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}`)
	}))
	defer up.Close()

	cfg := &config.Config{
		Window:          config.Duration(2 * time.Second),
		NonStreamWindow: config.Duration(2 * time.Second),
		OrderTimeout:    config.Duration(5 * time.Second),
		CooldownBase:    config.Duration(50 * time.Millisecond),
		CooldownMax:     config.Duration(100 * time.Millisecond),
		Upstreams:       []config.Upstream{{Name: "a", Kind: "anthropic", BaseURL: up.URL}},
		Models:          map[string][]config.Target{"m": {{Upstream: "a", Model: "m-up"}}},
	}
	eng := NewEngine(cfg, &http.Client{}, NewHealth(time.Second, time.Second, time.Minute), metrics.New(), nil)

	body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	eng.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", rec.Code, rec.Body.String())
	}
	var got struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens int `json:"prompt_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Choices) != 1 || got.Choices[0].Message.Content != "hey" || got.Choices[0].FinishReason != "stop" {
		t.Fatalf("converted = %s", rec.Body.String())
	}
	if got.Usage.PromptTokens != 3 {
		t.Fatalf("usage = %+v", got.Usage)
	}
}
