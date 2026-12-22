//go:build linux

package failover

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"github.com/Syuam/failover-gw/internal/config"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDiskEnvelopeReplay(t *testing.T) {
	for _, mapped := range []bool{false, true} {
		body := ` {"input":"first", "model": "m", "future":"` + strings.Repeat("x", 5<<20) + `", "stream":true, "last": 42 } `
		calls := make(chan [32]byte, 2)
		serve := func(status int) *httptest.Server {
			return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, err := io.ReadAll(r.Body)
				if err != nil || int64(len(b)) != r.ContentLength || !json.Valid(b) {
					t.Error("bad replay", err)
				}
				if mapped && (!bytes.Contains(b, []byte(`"model":"m-up"`)) || !bytes.Contains(b, []byte(`"last": 42`)) || !bytes.Contains(b, []byte(`"input":"first"`))) {
					t.Error("lost field")
				}
				calls <- sha256.Sum256(b)
				w.WriteHeader(status)
				w.Write([]byte("ok"))
			}))
		}
		a, b := serve(503), serve(200)
		defer a.Close()
		defer b.Close()
		cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
		cfg.StatusOrRefusedOnly = true
		cfg.SpoolDir = t.TempDir()
		cfg.SpoolMaxMiB = 8
		cfg.SpoolWorkers = 1
		if !mapped {
			for i := range cfg.Models["m"] {
				cfg.Models["m"][i].Model = "m"
			}
		}
		e := newTestEngine(t, cfg)
		req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body))
		req.ContentLength = -1
		w := httptest.NewRecorder()
		e.ServeHTTP(w, req)
		if w.Code != 200 || len(calls) != 2 || e.spool.used.Load() != 0 {
			t.Fatal(w.Code, len(calls), e.spool.used.Load())
		}
		one, two := <-calls, <-calls
		if one != two || (!mapped && one != sha256.Sum256([]byte(body))) {
			t.Fatal("changed replay")
		}
	}
}
func TestPoolSharedCapacity(t *testing.T) {
	e := &Engine{cfg: &config.Config{StatusOrRefusedOnly: true, SpoolDir: t.TempDir(), SpoolMaxMiB: 8}}
	capture := func(n int) (*replayFile, error) {
		return e.capture(httptest.NewRequest("POST", "/", strings.NewReader(strings.Repeat("x", n<<20))))
	}
	a, err := capture(5)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = capture(4); err != errStorage {
		t.Fatal(err)
	}
	a.commit()
	b, err := capture(8)
	if err != nil {
		t.Fatal(err)
	}
	b.commit()
	if e.spool.used.Load() != 0 {
		t.Fatal("leaked reservation")
	}
}
