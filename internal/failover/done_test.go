package failover

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/metrics"
)

// A keep-alive upstream may leave the connection open after [DONE]. The
// gateway must finish the response on the terminal frame instead of waiting
// for EOF, otherwise every request would hang until the client gives up.
func TestDoneTerminatesWithoutEOF(t *testing.T) {
	var calls int
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"choices":[{"delta":{"content":"x"}}]}`+"\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer up.Close()

	cfg := &config.Config{
		Window:          config.Duration(2 * time.Second),
		NonStreamWindow: config.Duration(2 * time.Second),
		OrderTimeout:    config.Duration(5 * time.Second),
		CooldownBase:    config.Duration(50 * time.Millisecond),
		CooldownMax:     config.Duration(100 * time.Millisecond),
		Upstreams:       []config.Upstream{{Name: "a", Kind: "openai", BaseURL: up.URL}},
		Models:          map[string][]config.Target{"m": {{Upstream: "a", Model: "m", Priority: 1}}},
	}
	eng := NewEngine(cfg, &http.Client{}, NewHealth(time.Second, time.Second, time.Minute), metrics.New(), nil)

	body := `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))

	done := make(chan struct{})
	go func() {
		eng.ServeHTTP(rec, req)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ServeHTTP did not return after [DONE]; it is waiting for EOF")
	}
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"content":"x"`) {
		t.Fatalf("status = %d, body = %q", rec.Code, rec.Body.String())
	}
}
