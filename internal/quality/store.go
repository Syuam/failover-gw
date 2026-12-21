// Package quality records completed upstream attempt chains, not request bodies.
package quality

import (
	"database/sql"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

type Attempt struct {
	Req         string `json:"req"`
	At          int64  `json:"at"`
	Channel     string `json:"channel"`
	Supplier    string `json:"supplier"`
	Group       string `json:"group"`
	Model       string `json:"model"`
	Status      int    `json:"status"`
	Reason      string `json:"reason"`
	MS          int64  `json:"ms"`
	Rescued     bool   `json:"rescued"`
	FirstMS     int64  `json:"first_ms"`
	InputTokens int    `json:"input_tokens"`
	WindowMS    int64  `json:"window_ms"`
	Stream      bool   `json:"stream"`

	// Count ≥ 2 distinguishes a measured 0 ms interval from no second delta.
	OutputCount    int   `json:"output_count"`
	SecondMS       int64 `json:"second_ms"`
	MaxGapMS       int64 `json:"max_gap_ms"`
	HeartbeatMS    int64 `json:"heartbeat_ms"`
	Interrupted    bool  `json:"interrupted"`
	SecondLimitSec int   `json:"second_limit_sec"`
}

var beijing = time.FixedZone("UTC+8", 8*3600)

func today(now time.Time) time.Time {
	y, m, d := now.In(beijing).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, beijing)
}

func oldest(now time.Time) int64 { return today(now).AddDate(0, 0, -29).UnixMilli() }

const (
	fields = `req, at_ms, channel, supplier, group_name, model, status, reason, ms, rescued, first_ms, input_tokens, window_ms, stream,
		output_count, second_ms, max_gap_ms, heartbeat_ms, interrupted, second_limit_sec`
	failed   = `reason NOT IN ('ok','canceled')`
	maxChain = 256
)

type Store struct {
	db      *sql.DB
	since   int64
	dropped atomic.Uint64 // lost attempts since process start, not lost chains
	mu      sync.RWMutex
	closed  bool
	queue   chan []Attempt
	done    chan struct{}
	once    sync.Once
	err     error
	windows windowCache
}

func Open(path string) (*Store, error) {
	if path == "" || path == ":memory:" || strings.HasPrefix(path, "file:") {
		return nil, errors.New("expected local quality database filename")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	// One bounded page cache. Readers never run on the gateway request path.
	db.SetMaxOpenConns(1)
	s := &Store{db: db, queue: make(chan []Attempt, 256), done: make(chan struct{})}
	for _, q := range []string{
		// Bound the audit file on small hosts (1 GiB at 4 KiB/page).
		`PRAGMA max_page_count=262144`, `PRAGMA busy_timeout=1500`, `PRAGMA cache_size=-2048`, `PRAGMA temp_store=FILE`,
		`PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, `PRAGMA wal_autocheckpoint=512`,
		`CREATE TABLE IF NOT EXISTS quality_meta (id INTEGER PRIMARY KEY, since INTEGER NOT NULL)`,
		`INSERT OR IGNORE INTO quality_meta VALUES (1, unixepoch())`,
		`CREATE TABLE IF NOT EXISTS attempts (
		 id INTEGER PRIMARY KEY, req TEXT NOT NULL, at_ms INTEGER NOT NULL,
		 channel TEXT NOT NULL, supplier TEXT NOT NULL, group_name TEXT NOT NULL, model TEXT NOT NULL,
		 status INTEGER NOT NULL, reason TEXT NOT NULL, ms INTEGER NOT NULL, rescued INTEGER NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS attempts_time ON attempts(at_ms)`,
		`CREATE INDEX IF NOT EXISTS attempts_req ON attempts(req)`,
		`CREATE INDEX IF NOT EXISTS attempts_failed ON attempts(at_ms) WHERE ` + failed,
	} {
		if _, err := db.Exec(q); err != nil {
			db.Close()
			return nil, err
		}
	}
	if err := db.QueryRow(`SELECT since FROM quality_meta WHERE id=1`).Scan(&s.since); err != nil {
		db.Close()
		return nil, err
	}
	if err := migrateTiming(db); err != nil {
		db.Close()
		return nil, err
	}
	go s.run()
	return s, nil
}

// Record copies a whole chain or drops it. No SQL or waiting for queue space.
func (s *Store) Record(chain []Attempt) {
	if len(chain) == 0 {
		return
	}
	drop := func() { s.dropped.Add(uint64(len(chain))) }
	if len(chain) > maxChain {
		drop()
		return
	}
	// Bound retained bytes, including substrings of large request buffers.
	budget := 32 << 10
	for _, a := range chain {
		budget -= 128 + len(a.Req) + len(a.Channel) + len(a.Supplier) + len(a.Group) + len(a.Model) + len(a.Reason)
		if budget < 0 {
			drop()
			return
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || len(s.queue) == cap(s.queue) {
		drop()
		return
	}
	copyChain := make([]Attempt, len(chain))
	for i, a := range chain {
		a.Req, a.Channel, a.Supplier = strings.Clone(a.Req), strings.Clone(a.Channel), strings.Clone(a.Supplier)
		a.Group, a.Model, a.Reason = strings.Clone(a.Group), strings.Clone(a.Model), strings.Clone(a.Reason)
		copyChain[i] = a
	}
	select {
	case s.queue <- copyChain:
	default:
		drop()
	}
}

func (s *Store) Close() error {
	s.once.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.queue)
		s.mu.Unlock()
		<-s.done
		s.err = errors.Join(s.err, s.db.Close())
	})
	return s.err
}

func (s *Store) run() {
	defer close(s.done)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	batch := make([]Attempt, 0, 512)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := s.write(batch); err != nil {
			s.dropped.Add(uint64(len(batch)))
			s.err = err
			slog.Error("quality batch lost", "attempts", len(batch), "err", err)
		}
		clear(batch)
		batch = batch[:0]
	}
	// Limit delete transactions so a large backlog cannot starve ingestion.
	var nextPrune time.Time
	for {
		select {
		case chain, ok := <-s.queue:
			if !ok {
				flush()
				return
			}
			batch = append(batch, chain...)
			if len(batch) >= 256 {
				flush()
			}
		case now := <-tick.C:
			flush()
			if !now.Before(nextPrune) {
				res, err := s.db.Exec(`DELETE FROM attempts WHERE id IN
					(SELECT id FROM attempts WHERE at_ms < ? LIMIT 1000)`, oldest(now))
				if err != nil {
					slog.Error("quality retention", "err", err)
					nextPrune = now.Add(time.Minute)
				} else if n, _ := res.RowsAffected(); n < 1000 {
					nextPrune = today(now).AddDate(0, 0, 1)
				}
			}
		}
	}
}

func (s *Store) write(batch []Attempt) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT INTO attempts (` + fields + `) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	cutoff := oldest(time.Now())
	for _, a := range batch {
		if a.At < cutoff {
			continue
		}
		if _, err := stmt.Exec(a.Req, a.At, a.Channel, a.Supplier, a.Group, a.Model, a.Status, a.Reason, a.MS, a.Rescued,
			a.FirstMS, a.InputTokens, a.WindowMS, a.Stream, a.OutputCount, a.SecondMS, a.MaxGapMS,
			a.HeartbeatMS, a.Interrupted, a.SecondLimitSec); err != nil {
			return err
		}
	}
	return tx.Commit()
}
