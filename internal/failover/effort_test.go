package failover

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
)

func TestEffortAuthorizationAndForwarding(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		if payload["vendor"] != "preserved" {
			t.Error("dropped extension")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"seen":    payload,
			"choices": []any{map[string]any{"message": map[string]string{"content": "ok"}}},
		})
	}))
	defer up.Close()
	cfg := testConfig(t, up.URL, up.URL, time.Second, time.Second)
	cfg.MasterKey = "admin"
	cfg.Models["m"] = []config.Target{{Upstream: "a", Model: "actual-medium"}}
	cfg.Models["m-high"] = []config.Target{{Upstream: "a", Model: "special"}}
	cfg.Models["solo-low"] = []config.Target{{Upstream: "a", Model: "remote-low"}}
	e := newTestEngine(t, cfg)
	k, err := e.keys.Create("base only")
	if err != nil {
		t.Fatal(err)
	}
	e.keys.Update(k.ID, func(item *APIKey) {
		item.Models = map[string]KeyModelScope{"m": {}}
	})
	for _, tc := range []struct {
		key, fields string
		status      int
		model, want string
	}{
		{k.ID, `"model":"m"`, 200, "actual", "medium"},
		{k.ID, `"model":"m-XHIGH"`, 200, "actual", "xhigh"},
		{k.ID, `"model":"m","reasoning_effort":"low"`, 200, "actual", "low"},
		{k.ID, `"model":"m-low","reasoning_effort":"high"`, 400, "", ""},
		{k.ID, `"model":"m-high-low"`, 400, "", ""},
		{k.ID, `"model":"m-high"`, 403, "", ""},
		{k.ID, `"model":"m","reasoning_effort":"high"`, 403, "", ""},
		{k.ID, `"model":"m-highspeed"`, 404, "", ""},
		{k.ID, `"model":"m-max-pool"`, 404, "", ""},
		{"admin", `"model":"solo-low"`, 200, "remote", "low"},
		{"admin", `"model":"solo","reasoning_effort":"low"`, 200, "remote", "low"},
		{"admin", `"model":"solo"`, 404, "", ""},
		{"admin", `"model":"m-high"`, 200, "special", "high"},
		{"admin", `"model":"m","reasoning_effort":"high"`, 200, "special", "high"},
	} {
		r := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{`+tc.fields+`,"vendor":"preserved"}`))
		r.Header.Set("Authorization", "Bearer "+tc.key)
		w := httptest.NewRecorder()
		e.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("%s: got %d, want %d: %s", tc.fields, w.Code, tc.status, w.Body.String())
		}
		if w.Code == 200 {
			var result struct{ Seen map[string]string }
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || result.Seen["model"] != tc.model || result.Seen["reasoning_effort"] != tc.want {
				t.Fatalf("%s: unexpected response: %s", tc.fields, w.Body.String())
			}
		}
	}
}

func TestEffortAnthropic(t *testing.T) {
	for _, tc := range []struct{ client, effort, mode string }{
		{"m", "high", "adaptive"}, {"m-max", "max", "adaptive"},
		{"m-minimal", "low", "adaptive"}, {"m-none", "", "disabled"},
	} {
		body := []byte(`{"model":"` + tc.client + `","messages":[{"role":"user","content":"hi"}]}`)
		r, err := newAnthropicAdapter().buildRequest(t.Context(), config.Upstream{BaseURL: "http://example.invalid"}, "claude-high", body)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		var p struct {
			Model    string
			Thinking map[string]string
			Output   map[string]string `json:"output_config"`
		}
		if json.Unmarshal(data, &p) != nil || p.Model != "claude" || p.Thinking["type"] != tc.mode || p.Output["effort"] != tc.effort {
			t.Fatalf("%s: unexpected payload %s", tc.client, data)
		}
	}
}

func TestUnifiedEffortFailover(t *testing.T) {
	const base = "gemini-3.8-flash"
	for _, stream := range []bool{false, true} {
		calls := make(chan string, 12)
		server := func(name string) *httptest.Server {
			return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var p map[string]any
				if json.NewDecoder(r.Body).Decode(&p) != nil || p["model"] != base || p["reasoning_effort"] != "high" {
					t.Errorf("unexpected upstream request: %v", p)
				}
				calls <- name
				if name == "first" {
					w.WriteHeader(500)
					return
				}
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, "data: {\"model\":\"gemini-3.8-flash-high\",\"choices\":[{\"delta\":{\"content\":\"keep-high\"}}]}\n\ndata: [DONE]\n\n")
				} else {
					io.WriteString(w, `{"model":"gemini-3.8-flash-high","choices":[{"message":{"content":"keep-high"}}]}`)
				}
			}))
		}
		a, b := server("first"), server("second")
		defer a.Close()
		defer b.Close()
		cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
		cfg.Models[base] = []config.Target{{Upstream: "a", Model: base, Priority: 100}, {Upstream: "b", Model: base, Priority: 1}}
		e := newTestEngine(t, cfg)
		body := `{"model":"gemini-3.8-flash-high"}`
		if stream {
			body = `{"model":"gemini-3.8-flash","reasoning_effort":"high","stream":true}`
		}
		w := httptest.NewRecorder()
		e.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
		out := w.Body.String()
		if w.Code != 200 || len(calls) < 2 || <-calls != "first" || !strings.Contains(out, `"model":"gemini-3.8-flash"`) || !strings.Contains(out, "keep-high") || (stream && !strings.Contains(out, "data: [DONE]")) {
			t.Fatalf("stream=%v: %d %s", stream, w.Code, out)
		}
	}
}
