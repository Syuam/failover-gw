package failover

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/yourorg/failover-gw/internal/config"
)

// errUnsupported marks a request this adapter cannot express upstream (for
// example tools on the text-only Anthropic adapter). It is a request fault:
// the hop must not cool the upstream down.
var errUnsupported = errors.New("request not supported by this upstream adapter")

// adapter translates between the OpenAI-shaped client surface and one
// upstream wire protocol.
type adapter interface {
	// buildRequest turns the client body into an upstream request.
	buildRequest(ctx context.Context, up config.Upstream, model string, body []byte) (*http.Request, error)
	// feed classifies one upstream SSE line and returns the client frames it
	// produces (zero or more, already SSE-encoded).
	feed(line []byte) (SniffResult, [][]byte)
	// effectiveBody reports whether a complete non-stream body carries content.
	effectiveBody(body []byte) bool
	// convertBody turns a non-stream upstream body into an OpenAI-shaped body.
	convertBody(body []byte) ([]byte, error)
}

func adapterFor(kind string) (adapter, error) {
	switch kind {
	case "", "openai":
		return openaiAdapter{}, nil
	case "anthropic":
		return newAnthropicAdapter(), nil
	}
	return nil, fmt.Errorf("unsupported upstream kind %q", kind)
}
