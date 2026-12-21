package quality

import (
	"database/sql"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestLegacyTimingMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quality.sqlite")
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE attempts (
		id INTEGER PRIMARY KEY, req TEXT NOT NULL, at_ms INTEGER NOT NULL,
		channel TEXT NOT NULL, supplier TEXT NOT NULL, group_name TEXT NOT NULL, model TEXT NOT NULL,
		status INTEGER NOT NULL, reason TEXT NOT NULL, ms INTEGER NOT NULL, rescued INTEGER NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	if _, err := db.Exec(`INSERT INTO attempts VALUES(1,'old',?,'a','s','g','m',200,'ok',91000,0)`, now); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	s := openTest(t, path)
	a := Attempt{Req: "new", At: now, Channel: "a", Model: "m", Status: 200, Reason: "ok", MS: 91000,
		FirstMS: 1250, InputTokens: 10000, WindowMS: 31000, Stream: true}
	s.Record([]Attempt{a})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, path)
	var page struct{ Items []Attempt }
	get(t, s, "req=old", &page)
	if len(page.Items) != 1 || page.Items[0].MS != 91000 || page.Items[0].FirstMS != 0 {
		t.Fatalf("legacy: %+v", page)
	}
	get(t, s, "req=new", &page)
	if len(page.Items) != 1 || page.Items[0] != a {
		t.Fatalf("new: %+v", page)
	}
	if got := s.WindowStats(10000, 60)[[2]string{"a", "m"}]; got.N != 1 || got.P99 != 1.25 || got.Suggested != 0 {
		t.Fatalf("unexpected stats: %+v", got)
	}
}

func TestWindowStats(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "quality.sqlite"))
	now := time.Now()
	a := Attempt{At: now.UnixMilli(), Channel: "a", Model: "m", Status: 200, Reason: "ok", MS: 180000,
		Stream: true, InputTokens: 100000, WindowMS: 120000}
	var batch []Attempt
	for i := 1; i <= 100; i++ {
		a.Req, a.FirstMS = strconv.Itoa(i), int64(i)*1000+100
		batch = append(batch, a)
		b := a
		b.FirstMS = 1000
		if i <= 30 {
			b.Req, b.Model = "model"+a.Req, "other"
			batch = append(batch, b)
		}
		if i < 30 {
			b.Req, b.Channel, b.Model, b.FirstMS = "chan"+a.Req, "other", "m", 60000
			batch = append(batch, b)
		}
	}
	for _, req := range []string{"old", "future", "nonstream", "missing", "retry", "switched", "failed"} {
		b := a
		b.Req = req
		switch req {
		case "old":
			b.At = now.Add(-7*24*time.Hour - time.Minute).UnixMilli()
		case "future":
			b.At = now.Add(time.Hour).UnixMilli()
		case "nonstream":
			b.Stream = false
		case "missing":
			b.FirstMS = 0
		case "retry", "switched":
			prev := b
			prev.Reason, prev.FirstMS = "timeout", 0
			if req == "switched" {
				prev.Channel = "backup"
			}
			batch = append(batch, prev)
		case "failed":
			b.Reason = "stream"
		}
		batch = append(batch, b)
	}
	if err := s.write(batch); err != nil {
		t.Fatal(err)
	}
	stats := s.WindowStats(10000, 60)
	key := [2]string{"a", "m"}
	want := WindowStat{N: 100, P50: 50.1, P95: 95.1, P99: 99.1, Suggested: 90}
	if len(stats) != 3 || stats[key] != want || stats[[2]string{"a", "other"}].Suggested != 30 || stats[[2]string{"other", "m"}].Suggested != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	delete(stats, key)
	if s.WindowStats(10000, 60)[key] != want || s.WindowStats(10000, 5)[key].Suggested != 95 || s.WindowStats(0, 60)[key].Suggested != 100 {
		t.Fatal("cache isolation or dynamic cap failed")
	}
}
