package failover

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
)

func TestStatusOrRefusedOnly(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		body       string
		switchLine bool
	}{
		{"http400", 400, "", true}, {"http429", 429, "", true}, {"http503", 503, "", true},
		{"refused", 0, "", true}, {"empty", 200, "", false}, {"empty-terminal", 200, "data: [DONE]\n\n", false},
		{"stream-error", 200, "data: {\"error\":{\"code\":503}}\n\n", false},
		{"redirect", 302, "", false}, {"silent", 200, "", false}, {"reset", 200, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, backup atomic.Int32
			a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if tc.name == "reset" {
					c, _, _ := w.(http.Hijacker).Hijack()
					c.Close()
					return
				}
				w.WriteHeader(tc.status)
				if tc.name == "silent" {
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				io.WriteString(w, tc.body)
			}))
			defer a.Close()
			if tc.name == "refused" {
				a.Close()
			}
			b := sseUpstream(t, &backup, "ok")
			defer b.Close()
			cfg := testConfig(t, a.URL, b.URL, 250*time.Millisecond, time.Second)
			cfg.StatusOrRefusedOnly = true
			cfg.OrderTimeout = config.Duration(500 * time.Millisecond)
			cfg.FastRetry = 1
			rec := doRequest(t, newTestEngine(t, cfg), true)
			if calls.Load() > 1 || (backup.Load() == 1) != tc.switchLine || (rec.Code == 200) != (tc.switchLine || (tc.status == 200 && tc.name != "reset")) {
				t.Fatalf("primary=%d backup=%d status=%d", calls.Load(), backup.Load(), rec.Code)
			}
			if !tc.switchLine && rec.Header().Get("X-Failover-Retry") != "exhausted" {
				t.Fatal("missing replay guard")
			}
		})
	}
	for _, err := range []error{ErrWindow, errors.New("local 400"), fmt.Errorf("%w: %w", errPreHeader, syscall.ETIMEDOUT), fmt.Errorf("%w: %w", errPreHeader, syscall.ECONNRESET)} {
		if canSwitchUpstream(err) {
			t.Fatal(err)
		}
	}
}

func TestSubImmediateResponses(t *testing.T) {
	for _, end := range []string{`{"type":"response.completed","response":{"output":[]}}`, `{"type":"response.failed","error":{"message":"private-supplier"}}`} {
		release := make(chan struct{})
		a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "event: sub2api.timing\ndata: {\"type\":\"sub2api.timing\"}\n\ndata: {\"type\":\"vendor.future\"}\n\n")
			fmt.Fprint(w, "data: {\"type\":\"response.created\"}\n\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\"}}\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			fmt.Fprintf(w, "data: %s\n\n", end)
		}))
		defer a.Close()
		var backup atomic.Int32
		b := sseUpstream(t, &backup, "backup")
		defer b.Close()
		cfg := testConfig(t, a.URL, b.URL, time.Second, 3*time.Second)
		cfg.StatusOrRefusedOnly = true
		gw := httptest.NewServer(newTestEngine(t, cfg))
		defer gw.Close()
		c := &http.Client{Timeout: 2 * time.Second}
		resp, err := c.Post(gw.URL+"/v1/responses", "application/json", strings.NewReader(`{"model":"m","stream":true,"input":"hi"}`))
		if err != nil {
			t.Fatal(err)
		}
		reader := bufio.NewReader(resp.Body)
		for _, want := range []string{"sub2api.timing", "vendor.future", "response.created", "response.output_item.added"} {
			event, err := reader.ReadString('\n')
			if err != nil || !strings.Contains(event, want) {
				t.Fatal(event, err)
			}
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					t.Fatal(err)
				}
				if line == "\n" {
					break
				}
			}
		}
		close(release)
		body, err := io.ReadAll(reader)
		resp.Body.Close()
		if err != nil || backup.Load() != 0 || strings.Contains(string(body), "private-supplier") || !strings.Contains(string(body), map[bool]string{true: "response.completed", false: "error"}[strings.Contains(end, "completed")]) {
			t.Fatal(string(body), err, backup.Load())
		}
	}
}

func TestSubOrderDeadlineSpansOutput(t *testing.T) {
	var backup atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(110 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"visible\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer a.Close()
	b := sseUpstream(t, &backup, "backup")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, 50*time.Millisecond, 2*time.Second)
	cfg.StatusOrRefusedOnly = true
	cfg.OrderTimeout = config.Duration(350 * time.Millisecond)
	start := time.Now()
	r := doRequest(t, newTestEngine(t, cfg), true)
	if elapsed := time.Since(start); elapsed > time.Second || elapsed < 300*time.Millisecond || !strings.Contains(r.Body.String(), "visible") || backup.Load() != 0 {
		t.Fatalf("elapsed=%v backup=%d body=%s", elapsed, backup.Load(), r.Body.String())
	}
}
