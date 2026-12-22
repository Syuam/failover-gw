package failover

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"
)

// Only a protocol bridge needs to decode the supplier response.
func sameProtocol(ad adapter) bool {
	switch ad.(type) {
	case *nativeAdapter, openaiAdapter:
		return true
	}
	return false
}

// A successful HTTP response commits this hop. Never inspect, accumulate,
// rewrite or append to its payload, even if the transport later breaks.
func relaySubResponse(w http.ResponseWriter, resp *http.Response, ctx context.Context, r *http.Request, first *time.Time) (hopOutcome, int, error) {
	if p, _ := r.Context().Value(partsKey{}).(*largeParts); p != nil && p.file != nil {
		p.file.commit()
	}
	h := w.Header()
	h.Set("X-Failover-Retry", "exhausted")
	h.Set("X-Accel-Buffering", "no")
	h.Set("Cache-Control", "no-cache")
	// Do not expose supplier cookies, topology, request IDs or internal headers.
	for _, k := range []string{"Content-Type", "Content-Encoding", "Content-Length", "Content-Range"} {
		if v := resp.Header.Get(k); v != "" {
			h.Set(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	flush(w)
	buf := make([]byte, 32<<10)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if first.IsZero() {
				*first = time.Now()
			}
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				return outcomeClientGone, 0, writeErr
			}
			flush(w)
		}
		if err == io.EOF {
			return outcomeDelivered, resp.StatusCode, nil
		}
		if r.Context().Err() != nil {
			return outcomeClientGone, 0, r.Context().Err()
		}
		if errors.Is(context.Cause(ctx), ErrWindow) {
			return outcomeInterrupted, 0, ErrWindow
		}
		if err != nil {
			return outcomeInterrupted, 0, err
		}
	}
}
