package failover

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestSubArchiveAndRetry(t *testing.T) {
	for _, ok := range []bool{true, false} {
		one := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Request-ID", "supplier-1")
			w.WriteHeader(503)
			io.WriteString(w, "secret-1\x00\xff")
		}))
		defer one.Close()
		two := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if ok {
				w.WriteHeader(201)
				io.WriteString(w, "unaltered")
				return
			}
			w.WriteHeader(403)
			io.WriteString(w, strings.Repeat("secret-2", 140000))
		}))
		defer two.Close()
		cfg := testConfig(t, one.URL, two.URL, time.Second, time.Second)
		cfg.StatusOrRefusedOnly = true
		e := newTestEngine(t, cfg)
		var logs bytes.Buffer
		e.log = slog.New(slog.NewTextHandler(&logs, nil))
		path := t.TempDir() + "/private.sqlite"
		closeDB, err := e.OpenErrorArchive(path)
		if err != nil {
			t.Fatal(err)
		}
		defer closeDB()
		st, _ := os.Stat(path)
		if st.Mode().Perm() != 0600 {
			t.Fatal(st.Mode())
		}
		req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"input":"private-input","model":"m","stream":true}`))
		req.Header.Set("X-Request-ID", "client-1")
		w := httptest.NewRecorder()
		e.ServeHTTP(w, req)
		if strings.Contains(w.Body.String()+logs.String(), "secret-") || (ok && (w.Code != 201 || w.Body.String() != "unaltered")) || (!ok && w.Code != 502) {
			t.Fatal(w.Code)
		}
		var count int
		var chain string
		var body []byte
		if err = e.errorDB.QueryRow(`select req,body from upstream_errors where hop=1 and status=503 and upstream_request_id='supplier-1' and client_request_id='client-1'`).Scan(&chain, &body); err != nil || string(body) != "secret-1\x00\xff" {
			t.Fatal(err, len(body))
		}
		if !ok {
			if err = e.errorDB.QueryRow(`select count(*) from upstream_errors where req=? and hop=2 and truncated=1 and length(body)=?`, chain, maxErrorBytes).Scan(&count); err != nil || count != 1 {
				t.Fatal(err, count)
			}
		}
		if _, err = e.errorDB.Exec(`update upstream_errors set at_ms=1`); err != nil {
			t.Fatal(err)
		}
		e.PruneErrors()
		if err = e.errorDB.QueryRow(`select count(*) from upstream_errors`).Scan(&count); err != nil || count != 0 {
			t.Fatal(fmt.Sprint(err), count)
		}
	}
}
