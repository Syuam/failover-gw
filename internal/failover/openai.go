package failover

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/Syuam/failover-gw/internal/config"
)

// openaiAdapter preserves vendor fields while normalizing the model and effort.
type openaiAdapter struct{}

func (openaiAdapter) buildRequest(ctx context.Context, up config.Upstream, model string, body []byte) (*http.Request, error) {
	rewritten, err := rewriteModel(body, model)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, up.BaseURL+"/chat/completions", bytes.NewReader(rewritten))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream, application/json")
	if up.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+up.APIKey)
	}
	for k, v := range up.Headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

func (openaiAdapter) feed(line []byte) (SniffResult, [][]byte) {
	s := &Sniffer{Kind: "openai"}
	result := s.Feed(line)
	if result == SniffTerminal {
		return result, [][]byte{[]byte("data: [DONE]\n\n")}
	}
	return result, [][]byte{cleanEvent(line)}
}

func (openaiAdapter) effectiveBody(body []byte) bool { return EffectiveBody(body) }

func (openaiAdapter) convertBody(body []byte) ([]byte, error) { return cleanWire(body, ""), nil }

func rewriteModel(body []byte, model string) ([]byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	var client, field string
	for key, raw := range m {
		switch {
		case strings.EqualFold(key, "model"):
			if key != "model" || json.Unmarshal(raw, &client) != nil {
				return nil, errUnsupported
			}
		case strings.EqualFold(key, "reasoning_effort"):
			if key != "reasoning_effort" || json.Unmarshal(raw, &field) != nil {
				return nil, errUnsupported
			}
		}
	}
	base, effort := targetEffort(model, client, field)
	m["model"], _ = json.Marshal(base)
	if effort != "" {
		m["reasoning_effort"], _ = json.Marshal(effort)
	}
	return json.Marshal(m)
}
