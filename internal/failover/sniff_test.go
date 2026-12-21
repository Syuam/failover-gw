package failover

import "testing"

func TestSniffer(t *testing.T) {
	tests := []struct {
		name string
		line string
		want SniffResult
	}{
		{"role frame", `data: {"choices":[{"delta":{"role":"assistant"}}]}`, SniffActivity},
		{"content", `data: {"choices":[{"delta":{"content":"hi"}}]}`, SniffEffective},
		{"empty content", `data: {"choices":[{"delta":{"content":""}}]}`, SniffNothing},
		{"null content", `data: {"choices":[{"delta":{"content":null}}]}`, SniffNothing},
		{"reasoning", `data: {"choices":[{"delta":{"reasoning_content":"think"}}]}`, SniffEffective},
		{"empty tool", `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":""}}]}}]}`, SniffNothing},
		{"tool progress", `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"42"}}]}}]}`, SniffEffective},
		{"tool call", `data: {"choices":[{"delta":{"tool_calls":[{"id":"1"}]}}]}`, SniffEffective},
		{"finish only", `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`, SniffActivity},
		{"done", `data: [DONE]`, SniffTerminal},
		{"keepalive", `: ping`, SniffNothing},
		{"event line", `event: message`, SniffNothing},
		{"garbage", `data: {not-json}`, SniffNothing},
	}
	s := &Sniffer{Kind: "openai"}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := s.Feed([]byte(tc.line)); got != tc.want {
				t.Fatalf("Feed(%q) = %v, want %v", tc.line, got, tc.want)
			}
		})
	}
}

func TestEffectiveBody(t *testing.T) {
	tests := []struct {
		name string
		body string
		want bool
	}{
		{"content", `{"choices":[{"message":{"content":"hi"}}]}`, true},
		{"empty content", `{"choices":[{"message":{"content":""}}]}`, false},
		{"null content", `{"choices":[{"message":{"content":null}}]}`, false},
		{"tool calls", `{"choices":[{"message":{"content":null,"tool_calls":[{"id":"1"}]}}]}`, true},
		{"legacy text", `{"choices":[{"text":"hi"}]}`, true},
		{"no choices", `{"choices":[]}`, false},
		{"garbage", `{}`, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := EffectiveBody([]byte(tc.body)); got != tc.want {
				t.Fatalf("EffectiveBody(%s) = %v, want %v", tc.body, got, tc.want)
			}
		})
	}
}
