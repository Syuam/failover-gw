package failover

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/quality"
)

func TestAuditFailoverChain(t *testing.T) {
	var calls atomic.Int32
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer a.Close()
	b := sseUpstream(t, &calls, "answer")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
	cfg.SingleAttempt = true
	e := newTestEngine(t, cfg)
	path := filepath.Join(t.TempDir(), "audit.db")
	db, err := quality.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	e.SetAudit(db)
	rec := doRequest(t, e, true)
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	db, err = quality.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	e.SetAudit(db)
	events := e.Events().Recent(1)
	w := httptest.NewRecorder()
	e.AdminQuality(w, httptest.NewRequest("GET", "/admin/api/quality?req="+events[0].Req, nil))
	var out struct{ Items []quality.Attempt }
	if err = json.Unmarshal(w.Body.Bytes(), &out); err != nil || len(out.Items) != 2 {
		t.Fatal(err, w.Body.String())
	}
	first, last := out.Items[0], out.Items[1]
	if first.Channel != "a" || first.Status != 503 || first.Reason != "5xx" || !first.Rescued || last.Channel != "b" || last.Reason != "ok" || last.Status != 200 || last.Model != "m" || last.Rescued {
		t.Fatal(out)
	}
	if !first.Stream || !last.Stream || first.FirstMS != 0 || last.FirstMS <= 0 || first.WindowMS <= 0 || last.WindowMS <= 0 {
		t.Fatalf("hop timing not recorded: %+v", out)
	}
	if stats := e.windowStats(10000, 60); len(stats) != 0 {
		t.Fatalf("rescued chain polluted single-hop stats: %+v", stats)
	}
}

func TestAuditTiming(t *testing.T) {
	var chain *auditChain
	chain.timing(0, 0, 0, false)
	chain = &auditChain{rows: []quality.Attempt{{Reason: "timeout"}, {Reason: "5xx"}}}
	chain.timing(0, 5000, 30*time.Second, true)
	chain.timing(0, 0, 0, false) // a local rejection issued no outbound calls
	chain.rows = append(chain.rows, quality.Attempt{Reason: "ok", MS: 45000})
	chain.timing(500*time.Microsecond, 5000, 45*time.Second, true)
	for _, a := range chain.rows[:2] {
		if !a.Stream || a.WindowMS != 30000 || a.InputTokens != 5000 || a.FirstMS != 0 {
			t.Fatalf("retry timing: %+v", a)
		}
	}
	if a := chain.rows[2]; a.FirstMS != 1 || a.WindowMS != 45000 || !a.Stream {
		t.Fatalf("winner timing: %+v", a)
	}
	chain.rows = append(chain.rows, quality.Attempt{Reason: "ok", MS: 22000})
	chain.timing(0, 0, time.Second, true)
	if chain.rows[3].FirstMS != 0 {
		t.Fatal("missing first output was inferred from duration")
	}
}

func TestAuditOutcomes(t *testing.T) {
	for _, tt := range []struct {
		out    hopOutcome
		status int
		want   string
	}{{outcomeError, 429, "429"}, {outcomeError, 0, "network"}, {outcomeClientGone, 200, "canceled"}, {outcomeInterrupted, 200, "stream"}, {outcomeEmpty, 200, "empty"}, {outcomeWindow, 0, "timeout"}} {
		if got := auditReason(tt.out, tt.status, nil); got != tt.want {
			t.Errorf("%v: %s", tt, got)
		}
	}
}
