package quality

import (
	"context"
	"database/sql"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sync"
	"time"
)

const measured = `stream=1 AND reason='ok' AND first_ms>0`

// Zero means unmeasured. Never backfill first output from total hop time.
func migrateTiming(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, col := range []string{"first_ms", "input_tokens", "window_ms", "stream",
		"output_count", "second_ms", "max_gap_ms", "heartbeat_ms", "interrupted", "second_limit_sec"} {
		var exists bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_table_info('attempts') WHERE name=?)`, col).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			if _, err := tx.Exec(`ALTER TABLE attempts ADD COLUMN ` + col + ` INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
		}
	}
	if _, err := tx.Exec(`CREATE INDEX IF NOT EXISTS attempts_measured ON attempts(at_ms) WHERE ` + measured); err != nil {
		return err
	}
	return tx.Commit()
}

// WindowStat uses seconds. Suggested is zero until there are 30 samples.
type WindowStat struct {
	N             int
	P50, P95, P99 float64
	Suggested     int
}

type windowCache struct {
	mu      sync.Mutex
	expires time.Time
	params  [2]int
	stats   map[[2]string]WindowStat
}

// WindowStats is for admin reads only. Coalesce concurrent refreshes across
// engines sharing this store, and never serve suggestions for a different rule.
func (s *Store) WindowStats(tokensPerSecond, maxExtra int) map[[2]string]WindowStat {
	c := &s.windows
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	params := [2]int{tokensPerSecond, maxExtra}
	if c.params != params || !now.Before(c.expires) {
		stats, err := s.readWindows(now, tokensPerSecond, maxExtra)
		if err != nil {
			slog.Warn("quality window statistics unavailable", "err", err)
		}
		c.params, c.stats, c.expires = params, stats, now.Add(time.Minute)
	}
	return maps.Clone(c.stats)
}

func (s *Store) readWindows(now time.Time, tokensPerSecond, maxExtra int) (map[[2]string]WindowStat, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Range scan the partial time index; check the entire chain by attempts_req,
	// including retries before the cutoff and retries on the same channel.
	rows, err := s.db.QueryContext(ctx, `SELECT channel,model,first_ms,input_tokens FROM attempts a
		WHERE `+measured+` AND at_ms BETWEEN ? AND ?
		AND NOT EXISTS (SELECT 1 FROM attempts b WHERE b.req=a.req AND b.id<>a.id)`,
		now.Add(-7*24*time.Hour).UnixMilli(), now.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type samples struct{ raw, base []float64 }
	groups := make(map[[2]string]*samples)
	for rows.Next() {
		var key [2]string
		var ms int64
		var tokens int
		if err := rows.Scan(&key[0], &key[1], &ms, &tokens); err != nil {
			return nil, err
		}
		group := groups[key]
		if group == nil {
			group = &samples{}
			groups[key] = group
		}
		var extra float64
		if tokensPerSecond > 0 && maxExtra > 0 && tokens > 0 {
			extra = min(float64(maxExtra)*1000, float64(tokens)*1000/float64(tokensPerSecond))
		}
		group.raw = append(group.raw, float64(ms)/1000)
		group.base = append(group.base, float64(ms)-extra)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make(map[[2]string]WindowStat, len(groups))
	for key, g := range groups {
		n := len(g.raw)
		// Nearest rank, using per-request residuals rather than subtracting
		// a group average from a raw percentile.
		rank := func(p int) int { return (p*n - 1) / 100 }
		slices.Sort(g.raw)
		stat := WindowStat{N: n, P50: g.raw[rank(50)], P95: g.raw[rank(95)], P99: g.raw[rank(99)]}
		if n >= 30 {
			slices.Sort(g.base)
			stat.Suggested = max(30, int(math.Ceil(g.base[rank(99)]/1000)))
		}
		out[key] = stat
	}
	return out, nil
}
