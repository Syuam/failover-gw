package failover

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/yourorg/failover-gw/internal/config"
)

// openaiAdapter forwards OpenAI-compatible upstreams byte for byte, rewriting
// only the model name.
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
	return s.Feed(line), [][]byte{append([]byte(nil), line...)}
}

func (openaiAdapter) effectiveBody(body []byte) bool { return EffectiveBody(body) }

func (openaiAdapter) convertBody(body []byte) ([]byte, error) { return body, nil }

func rewriteModel(body []byte, model string) ([]byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	m["model"] = json.RawMessage(strconv.Quote(model))
	return json.Marshal(m)
}
