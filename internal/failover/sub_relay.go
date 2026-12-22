package failover

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

// Protocol bridges still need their translators. Native Sub replies need no
// conversion: the observer's classification must never rewrite their bytes.
func sameProtocol(ad adapter) bool {
	switch ad.(type) {
	case *nativeAdapter, openaiAdapter:
		return true
	}
	return false
}

func errorEvent(name string) bool {
	switch name {
	case "error", "response.error", "response.failed", "response.cancelled", "response.canceled":
		return true
	}
	return false
}

// Only inspect the protocol envelope. Never search generated text, tool
// arguments or arbitrary extension fields for error-like words.
func explicitFailure(payload []byte, declared string) bool {
	if errorEvent(declared) {
		return true
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(payload, &obj) != nil {
		return false
	}
	var typ string
	_ = json.Unmarshal(obj["type"], &typ)
	if errorEvent(typ) {
		return true
	}
	for _, v := range []map[string]json.RawMessage{obj, responseEnvelope(obj["response"])} {
		var status string
		_ = json.Unmarshal(v["status"], &status)
		if status == "failed" || status == "cancelled" || status == "canceled" {
			return true
		}
		raw := bytes.TrimSpace(v["error"])
		if nonEmptyJSON(raw) && !bytes.Equal(raw, []byte("false")) && !bytes.Equal(raw, []byte("0")) {
			return true
		}
	}
	return false
}
func responseEnvelope(raw json.RawMessage) map[string]json.RawMessage {
	var obj map[string]json.RawMessage
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &obj)
	}
	return obj
}

// Keep original line endings, including lone CR, for byte-identical delivery.
func splitWireLine(data []byte, eof bool) (int, []byte, error) {
	if len(data) > maxSSELine && bytes.IndexAny(data[:maxSSELine], "\r\n") < 0 {
		return 0, nil, errLineTooLong
	}
	if i := bytes.IndexAny(data, "\r\n"); i >= 0 {
		end := i + 1
		if data[i] == '\r' {
			if end == len(data) && !eof {
				return 0, nil, nil
			}
			if end < len(data) && data[end] == '\n' {
				end++
			}
		}
		return end, data[:end], nil
	}
	if eof && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}

// Buffer at most one bounded SSE event so even an event name after data,
// or an error split across multiple data lines, is sanitized before writing.
func relaySubStream(w http.ResponseWriter, br *bufio.Reader, ad adapter, ctx context.Context, r *http.Request, first *time.Time, p *outputProgress) (hopOutcome, int, error) {
	interruption := streamErrorFrame(upstreamDiedMessage)
	n, native := ad.(*nativeAdapter)
	if native {
		interruption = nativeError(n.path)
	}
	fail := func(err error) (hopOutcome, int, error) {
		if r.Context().Err() != nil {
			return outcomeClientGone, 0, r.Context().Err()
		}
		_, _ = w.Write(interruption)
		flush(w)
		return outcomeInterrupted, 0, err
	}
	s := bufio.NewScanner(br)
	s.Buffer(make([]byte, 4096), maxSSELine+1)
	s.Split(splitWireLine)
	var raw, data []byte
	var declared string
	var terminal, hasData, started bool
	emit := func() error {
		payload := data
		if !hasData {
			payload = bytes.TrimSpace(raw)
		}
		if explicitFailure(payload, declared) {
			p.diag.lastData = time.Now()
			p.diag.failed(payload, declared)
			return errRelayFailure
		}
		if hasData {
			now := time.Now()
			p.diag.lastData = now
			line := append([]byte("data: "), data...)
			if native {
				n.event = declared
			}
			result, _ := ad.feed(line) // Stats only; never use converted frames or parser rejection.
			if native {
				p.diag.last = n.lastEvent
				n.event = ""
			} else {
				p.diag.last = "data"
			}
			if result == SniffEffective || result == SniffComplete {
				if first.IsZero() {
					*first = now
				}
				p.advance(now)
			}
			if result == SniffComplete || result == SniffTerminal || bytes.Equal(bytes.TrimSpace(data), []byte("[DONE]")) || (!native && hasFinishReason(line)) {
				terminal = true
			}
		}
		_, err := w.Write(raw)
		flush(w)
		return err
	}
	for s.Scan() {
		if errors.Is(context.Cause(ctx), ErrWindow) {
			return fail(ErrWindow)
		}
		line := s.Bytes()
		if len(raw)+len(line) > maxSSELine {
			return fail(errLineTooLong)
		}
		raw = append(raw, line...)
		field := bytes.TrimRight(line, "\r\n")
		if !started {
			field = bytes.TrimPrefix(field, []byte("\xef\xbb\xbf"))
			started = true
		}
		if len(field) == 0 {
			if err := emit(); err != nil {
				if err == errRelayFailure {
					return fail(err)
				}
				return outcomeClientGone, 0, err
			}
			raw = raw[:0]
			data = data[:0]
			declared = ""
			hasData = false
			continue
		}
		key, value, _ := bytes.Cut(field, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(key) {
		case "event":
			declared = string(value)
		case "data":
			if hasData {
				data = append(data, '\n')
			}
			data = append(data, value...)
			hasData = true
		}
	}
	if errors.Is(context.Cause(ctx), ErrWindow) {
		return fail(ErrWindow)
	}
	if err := s.Err(); err != nil {

		return fail(err)
	}
	if len(raw) > 0 {
		if err := emit(); err != nil {
			if err == errRelayFailure {
				return fail(err)
			}
			return outcomeClientGone, 0, err
		}
	}
	// A clean EOF must not append synthetic bytes to an unknown future protocol.
	if !terminal {
		p.diag.reason = "upstream_early_eof"
		return outcomeInterrupted, 0, io.ErrUnexpectedEOF
	}
	return outcomeDelivered, 0, nil
}

var errRelayFailure = errors.New("upstream stream error")
