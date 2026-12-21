package failover

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestChatErrorEvent(t *testing.T) {
	s := Sniffer{}
	if s.Feed([]byte(`data: {"error":{"message":"private"}}`)) != SniffFailed || s.Feed([]byte(`data: {"error":null,"choices":[{"delta":{"content":"ok"}}]}`)) != SniffEffective {
		t.Fatal("unexpected error classification")
	}
}

func TestNativeProtocols(t *testing.T) {
	for _, path := range []string{"/messages", "/responses"} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprint(path, stream), func(t *testing.T) {
				var calls atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var p map[string]any
					if r.URL.Path != "/v1"+path || json.NewDecoder(r.Body).Decode(&p) != nil || p["model"] != "m-up" || p["reasoning_effort"] != nil {
						t.Errorf("bad request: %s %#v", r.URL, p)
					}
					if strings.Contains(fmt.Sprint(r.Header), "tenant") {
						t.Error("leaked credential")
					}
					if path == "/messages" {
						if r.Header.Get("X-Api-Key") == "" || p["system"] != "original" || p["output_config"].(map[string]any)["effort"] != "high" {
							t.Error("Messages mapping")
						}
					} else if p["reasoning"].(map[string]any)["effort"] != "high" || p["instructions"] != "original" {
						t.Error("Responses mapping")
					}
					if calls.Add(1) == 1 {
						if stream {
							io.WriteString(w, "event: error\ndata: {\"type\":\"error\",\"message\":\"secret\"}\n\n")
						} else {
							io.WriteString(w, `{"error":{"message":"secret"}}`)
						}
						return
					}
					if stream {
						w.Header().Set("Content-Type", "text/event-stream")
					}
					if path == "/messages" {
						if stream {
							fmt.Fprint(w, `event: message_start
data: {"type":"message_start","message":{"model":"m-up","usage":{"input_tokens":10}}}

event: content_block_delta
data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"kept"}}

event: message_stop
data: {"type":"message_stop"}

`)
						} else {
							fmt.Fprint(w, `{"model":"m-up","content":[{"type":"text","text":"kept"}],"usage":{"input_tokens":10}}`)
						}
					} else {
						result := `{"model":"m-up","output":[{"type":"message","content":[{"type":"output_text","text":"kept"}]}],"usage":{"input_tokens":10,"billing_usage":{"secret":1}}}`
						if stream {
							fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":%s}\n\n", result)
						} else {
							fmt.Fprint(w, result)
						}
					}
				}))
				defer server.Close()
				cfg := testConfig(t, server.URL+"/v1", server.URL+"/v1", time.Second, time.Second)
				cfg.MasterKey = "tenant"
				if path == "/messages" {
					cfg.Upstreams[0].Kind = "anthropic"
					cfg.Upstreams[1].Kind = "anthropic"
				}
				eng := newTestEngine(t, cfg)
				body := fmt.Sprintf(`{"model":"m-high","stream":%v,"system":"original","instructions":"original","input":"hi","messages":[{"role":"user","content":"hi"}]}`, stream)
				r := httptest.NewRequest("POST", "/v1"+path, strings.NewReader(body))
				if path == "/messages" {
					r.Header.Set("X-Api-Key", "tenant")
				} else {
					r.Header.Set("Authorization", "Bearer tenant")
				}
				rec := httptest.NewRecorder()
				eng.ServeHTTP(rec, r)
				s := rec.Body.String()
				if rec.Code != 200 || calls.Load() != 2 || strings.Contains(s, "secret") || !strings.Contains(s, `"model":"m"`) || !strings.Contains(s, "kept") || !strings.Contains(s, `"input_tokens":10`) || stream && !strings.HasSuffix(s, "\n\n") {
					t.Fatalf("bad response: %d %s", rec.Code, s)
				}
			})
		}
	}
}

func TestCleanupKeepsPublicUsage(t *testing.T) {
	frame := []byte(`data: {"usage":{"prompt_tokens":17,"billing_\u0075sage":{"total_tokens":999}},"choices":[{"delta":{"content":"billing_usage"}}]}`)
	got := cleanEvent(frame)
	if bytes.Contains(got, []byte("999")) || !bytes.Contains(got, []byte("17")) || !bytes.Contains(got, []byte(`"content":"billing_usage"`)) {
		t.Fatal(string(got))
	}
}

func TestLargeReplay(t *testing.T) {
	t.Run("memory", func(t *testing.T) { testLargeReplay(t, "") })
	t.Run("file", func(t *testing.T) { testLargeReplay(t, t.TempDir()) })
}

func testLargeReplay(t *testing.T, dir string) {
	var calls atomic.Int32
	image := strings.Repeat("Z", 5<<20)
	text := strings.Repeat("a\"b\\n", 1024)
	src, _ := json.Marshal(map[string]any{"model": "m", "messages": []any{map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": text}, map[string]any{"type": "image_url", "image_url": map[string]string{"url": "data:image/png;base64," + image}}}}}})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if !json.Valid(b) || int64(len(b)) != r.ContentLength || !bytes.Contains(b, []byte(image)) || !bytes.Contains(b, []byte(`a\"b\\n`)) {
			t.Error("damaged large request")
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(500)
			return
		}
		if !bytes.Contains(b, []byte(`"media_type":"image/png"`)) {
			t.Error("missing image")
		}
		io.WriteString(w, `{"content":[{"type":"text","text":"yes"}]}`)
	}))
	defer server.Close()
	cfg := testConfig(t, server.URL, server.URL, time.Second*10, time.Second*10)
	cfg.Upstreams[1].Kind = "anthropic"
	if dir != "" {
		cfg.SpoolDir, cfg.SpoolMaxMiB, cfg.SpoolWorkers, cfg.AdmissionUnits = dir, 64, 1, 48
	}
	eng := newTestEngine(t, cfg)
	t.Cleanup(func() {
		if eng.spool.used.Load() != 0 {
			t.Error("leaked replay reservation")
		}
	})
	r := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(src))
	r.ContentLength = -1
	rec := httptest.NewRecorder()
	eng.ServeHTTP(rec, r)
	if rec.Code != 200 || calls.Load() != 2 {
		t.Fatalf("%d %s", rec.Code, rec.Body.String())
	}
	r = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	r.ContentLength = maxRequest + 1
	rec = httptest.NewRecorder()
	eng.ServeHTTP(rec, r)
	if rec.Code != 413 {
		t.Fatal(rec.Code)
	}
}
