package quality

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func openTest(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func get(t *testing.T, s *Store, query string, out any) {
	t.Helper()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("GET", "/admin/api/quality?"+query, nil))
	if w.Code != 200 {
		t.Fatalf("%s: %d %s", query, w.Code, w.Body.String())
	}
	if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
		t.Fatal(err)
	}
}

func TestChainAndStats(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quality.sqlite")
	s := openTest(t, path)
	since := s.since
	now := time.Now()
	a := Attempt{Req: "abc", At: now.UnixMilli(), Channel: "A", Supplier: "S", Group: "G", Model: "M", Status: 429, Reason: "429", MS: 13, Rescued: true}
	b := a
	b.Channel, b.Reason, b.Status, b.Rescued = "B", "ok", 200, false
	chain := []Attempt{a, b}
	s.Record(chain)
	chain[0].Channel = "changed"
	c := a
	c.Req, c.Reason, c.Rescued = "def", "canceled", false
	s.Record([]Attempt{c})
	c.Req, c.Reason = "ghi", "timeout"
	s.Record([]Attempt{c})
	c.Req, c.At = "expired", oldest(now)-1
	s.Record([]Attempt{c})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, path)
	var stats struct {
		Rows    []summary
		Options map[string][]string
		Since   int64
		Dropped int
	}
	get(t, s, "supplier=S&group=G&model=M&channel=A", &stats)
	if len(stats.Rows) != 1 || stats.Since != since || since <= 0 || stats.Dropped != 0 || len(stats.Options["channel"]) != 2 {
		t.Fatalf("stats: %+v", stats)
	}
	r := stats.Rows[0]
	if r.Attempts != 3 || r.Canceled != 1 || r.Rescued != 1 || r.Failed != 2 || r.Reasons["429"] != 1 || r.Reasons["timeout"] != 1 || len(r.Reasons) != 2 {
		t.Fatalf("row: %+v", r)
	}
	var page struct {
		Items []Attempt
		Total int
	}
	get(t, s, "failures=1&channel=A&limit=1&offset=1", &page)
	if page.Total != 2 || len(page.Items) != 1 || page.Items[0] != a {
		t.Fatalf("page: %+v", page)
	}
	get(t, s, "failures=1&offset=2", &page)
	if page.Total != 2 || page.Items == nil || len(page.Items) != 0 {
		t.Fatalf("empty page: %+v", page)
	}
	get(t, s, "req=abc&channel=A&from=invalid", &page)
	if len(page.Items) != 2 || page.Items[0] != a || page.Items[1] != b {
		t.Fatalf("chain: %+v", page)
	}
	get(t, s, "req=expired", &page)
	if len(page.Items) != 0 {
		t.Fatal("expired chain returned")
	}
	get(t, s, "model="+url.QueryEscape("' OR 1=1 --"), &stats)
	if stats.Rows == nil || len(stats.Rows) != 0 {
		t.Fatal("model filter was not exact")
	}
}

func TestWindow(t *testing.T) {
	now := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)
	lo, hi, err := window(nil, now)
	if err != nil || lo != now.UnixMilli() || hi != now.Add(24*time.Hour).UnixMilli() {
		t.Fatalf("Beijing midnight %v %d %d", err, lo, hi)
	}
	lo, hi, err = window(url.Values{"from": {"2026-11-14"}, "to": {"2026-12-13"}}, now)
	if err != nil || hi-lo != (30*24*time.Hour).Milliseconds() {
		t.Fatalf("inclusive dates %v %d %d", err, lo, hi)
	}
	for _, raw := range []string{"from=2026-11-13", "to=2026-12-14", "from=2026-12-12&to=2026-12-11", "from=bad"} {
		q, _ := url.ParseQuery(raw)
		if _, _, err := window(q, now); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestConcurrentClose(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "quality.sqlite"))
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				s.Record([]Attempt{{Req: "x", At: time.Now().UnixMilli(), Reason: "ok"}})
			}
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	before := s.dropped.Load()
	s.Record([]Attempt{{}, {}})
	if s.dropped.Load() != before+2 {
		t.Fatal("closed store did not count dropped attempts")
	}
}
