package failover

import (
	"bytes"
	"context"
	"errors"
	"github.com/Syuam/failover-gw/internal/config"
	"io"
	"net/http/httptest"
	"os"
	"testing"
)

func TestReplayRanges(t *testing.T) {
	dir := t.TempDir()
	e := &Engine{cfg: &config.Config{SpoolDir: dir, SpoolMaxMiB: 64}}
	for _, tc := range []struct{ path, raw string }{
		{"responses", `{"input":"` + string(bytes.Repeat([]byte(`x\"y`), 1400000)) + `","model":"m"}`},
		{"responses", `{"input":[` + string(bytes.Repeat([]byte(`{"t":"abc"},`), 370000)) + `{}],"model":"m"}`},
		{"chat/completions", `{"messages":[` + string(bytes.Repeat([]byte(`{"role":"user","content":"123456789"},`), 120000)) + `{"role":"user","content":"hello"}],"model":"m","description":"` + string(bytes.Repeat([]byte("d"), 500)) + `"}`},
	} {
		raw := []byte(tc.raw)
		r := httptest.NewRequest("POST", "/v1/"+tc.path, bytes.NewReader(raw))
		r.ContentLength = -1
		f, err := e.capture(r)
		if err != nil {
			t.Fatal(err)
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
			t.Fatal("visible spool", err)
		}
		body, err := f.decode(r)
		if err != nil {
			t.Fatal(err)
		}
		if tc.path == "chat/completions" && f.parts.marker == nil {
			t.Fatal("history path not exercised")
		}
		for hop := 0; hop < 2; hop++ {
			req := httptest.NewRequest("POST", "/", bytes.NewReader(body))
			if err := f.parts.restore(req); err != nil {
				t.Fatal(err)
			}
			if req.ContentLength != int64(len(raw)) {
				t.Fatal(req.ContentLength)
			}
			again, err := req.GetBody()
			if err != nil {
				t.Fatal(err)
			}
			if hop == 1 {
				f.commit()
				if _, err := req.GetBody(); !errors.Is(err, os.ErrClosed) {
					t.Fatal(err)
				}
			}
			for _, b := range []io.ReadCloser{req.Body, again} {
				if e.spool.used.Load() != int64(len(raw)) {
					t.Fatal("early refund")
				}
				got, err := io.ReadAll(b)
				if err != nil || !bytes.Equal(got, raw) {
					t.Fatal("bad replay", err)
				}
				b.Close()
				b.Close()
			}
		}
		f.commit()
		if e.spool.used.Load() != 0 {
			t.Fatal("quota leak")
		}
	}
}
func TestReplayFailure(t *testing.T) {
	e := &Engine{cfg: &config.Config{SpoolDir: t.TempDir(), SpoolMaxMiB: 1}}
	for _, n := range []int64{-1, 2 << 20, 20} {
		r := httptest.NewRequest("POST", "/", bytes.NewReader(make([]byte, 2<<20)))
		r.ContentLength = n
		_, err := e.capture(r)
		if err == nil || e.spool.used.Load() != 0 {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest("POST", "/", bytes.NewReader([]byte("x"))).WithContext(ctx)
	if _, err := e.capture(r); err != context.Canceled || e.spool.used.Load() != 0 {
		t.Fatal(err)
	}
}
func TestAdmissionScale(t *testing.T) {
	e := &Engine{cfg: &config.Config{MaxInflight: 2010, LargeConcurrency: 2000, AdmissionUnits: 48096}}
	ctx := context.Background()
	for i := 0; i < 2000; i++ {
		r := e.acquire(ctx, 10<<20)
		if r == nil {
			t.Fatal(i)
		}
		defer e.release(r)
	}
	if e.acquire(ctx, 10<<20) != nil {
		t.Fatal("large cap")
	}
	for i := 0; i < 10; i++ {
		r := e.acquire(ctx, 1)
		if r == nil {
			t.Fatal("starvation")
		}
		defer e.release(r)
	}
	if e.acquire(ctx, 1) != nil {
		t.Fatal("total cap")
	}
}
