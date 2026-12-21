package quality

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"
)

var errQuery = errors.New("invalid quality query")

var dims = [...]string{"supplier", "channel", "group", "model"}
var columns = [...]string{"supplier", "channel", "group_name", "model"}

type summary struct {
	Channel  string           `json:"channel"`
	Supplier string           `json:"supplier"`
	Attempts int64            `json:"attempts"`
	Failed   int64            `json:"failed"`
	Canceled int64            `json:"canceled"`
	Rescued  int64            `json:"rescued"`
	Reasons  map[string]int64 `json:"reasons"`
}

func window(q url.Values, now time.Time) (int64, int64, error) {
	day := today(now)
	parse := func(key string) (time.Time, error) {
		if !q.Has(key) {
			return day, nil
		}
		return time.ParseInLocation(time.DateOnly, q.Get(key), beijing)
	}
	from, e1 := parse("from")
	to, e2 := parse("to")
	if e1 != nil || e2 != nil || from.After(to) || to.After(day) || from.UnixMilli() < oldest(now) {
		return 0, 0, errQuery
	}
	return from.UnixMilli(), to.AddDate(0, 0, 1).UnixMilli(), nil
}

// ServeHTTP requires the caller's administrator authentication middleware.
func (s *Store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		http.Error(w, errQuery.Error(), http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	result, err := s.query(ctx, q, time.Now())
	if errors.Is(err, errQuery) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err != nil {
		http.Error(w, "quality query unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

func (s *Store) query(ctx context.Context, q url.Values, now time.Time) (any, error) {
	if q.Has("req") {
		if q.Get("req") == "" {
			return nil, errQuery
		}
		rows, err := s.db.QueryContext(ctx, `SELECT `+fields+` FROM attempts
			WHERE req=? AND at_ms>=? ORDER BY id LIMIT ?`, q.Get("req"), oldest(now), maxChain)
		if err != nil {
			return nil, err
		}
		items, err := scanAttempts(rows)
		return map[string]any{"items": items}, err
	}
	lo, hi, err := window(q, now)
	if err != nil {
		return nil, err
	}
	if q.Get("anomalies") == "1" {
		return s.details(ctx, q, lo, hi, outputSample+` AND `+outputAnomaly)
	}
	if q.Get("failures") == "1" {
		return s.details(ctx, q, lo, hi, failed)
	}
	if q.Get("output") == "1" {
		return s.outputStats(ctx, q, lo, hi)
	}
	return s.stats(ctx, q, lo, hi)
}

func scanAttempts(rows *sql.Rows) ([]Attempt, error) {
	defer rows.Close()
	items := []Attempt{}
	for rows.Next() {
		var a Attempt
		if err := rows.Scan(&a.Req, &a.At, &a.Channel, &a.Supplier, &a.Group, &a.Model, &a.Status, &a.Reason, &a.MS, &a.Rescued,
			&a.FirstMS, &a.InputTokens, &a.WindowMS, &a.Stream, &a.OutputCount, &a.SecondMS, &a.MaxGapMS,
			&a.HeartbeatMS, &a.Interrupted, &a.SecondLimitSec); err != nil {
			return nil, err
		}
		items = append(items, a)
	}
	return items, rows.Err()
}

func attemptFilter(q url.Values, lo, hi int64, condition string) (string, []any) {
	where := ` FROM attempts WHERE at_ms>=? AND at_ms<? AND ` + condition
	args := []any{lo, hi}
	for i, key := range dims {
		if value := q.Get(key); value != "" {
			where += " AND " + columns[i] + "=?"
			args = append(args, value)
		}
	}
	return where, args
}

func (s *Store) details(ctx context.Context, q url.Values, lo, hi int64, condition string) (any, error) {
	param := func(name string, fallback int) (int, error) {
		if !q.Has(name) {
			return fallback, nil
		}
		return strconv.Atoi(q.Get(name))
	}
	offset, e1 := param("offset", 0)
	limit, e2 := param("limit", 30)
	if e1 != nil || e2 != nil || offset < 0 || limit < 1 || limit > 100 {
		return nil, errQuery
	}
	where, args := attemptFilter(q, lo, hi, condition)
	// Count and page must refer to the same snapshot, even for empty pages.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var total int64
	if err := tx.QueryRowContext(ctx, `SELECT count(*)`+where, args...).Scan(&total); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+fields+where+` ORDER BY at_ms DESC,id DESC LIMIT ? OFFSET ?`, append(args, limit, offset)...)
	if err != nil {
		return nil, err
	}
	items, err := scanAttempts(rows)
	return map[string]any{"items": items, "total": total}, err
}

func (s *Store) stats(ctx context.Context, q url.Values, lo, hi int64) (any, error) {
	// Stream grouped counts rather than loading attempts. Options span the
	// selected dates so changing one filter doesn't hide the other choices.
	rows, err := s.db.QueryContext(ctx, `SELECT supplier,channel,group_name,model,reason,count(*),sum(rescued)
		FROM attempts WHERE at_ms>=? AND at_ms<? GROUP BY supplier,channel,group_name,model,reason`, lo, hi)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var options [4]map[string]bool
	for i := range options {
		options[i] = make(map[string]bool)
	}
	groups := make(map[[2]string]*summary)
	out := []*summary{}
	for rows.Next() {
		var v [4]string
		var reason string
		var n, rescued int64
		if err := rows.Scan(&v[0], &v[1], &v[2], &v[3], &reason, &n, &rescued); err != nil {
			return nil, err
		}
		match := true
		for i, key := range dims {
			if v[i] != "" {
				options[i][v[i]] = true
			}
			if filter := q.Get(key); filter != "" && filter != v[i] {
				match = false
			}
		}
		if !match {
			continue
		}
		k := [2]string{v[0], v[1]}
		r := groups[k]
		if r == nil {
			r = &summary{Channel: v[1], Supplier: v[0], Reasons: make(map[string]int64)}
			groups[k] = r
			out = append(out, r)
		}
		r.Attempts += n
		switch reason {
		case "ok":
		case "canceled":
			r.Canceled += n
		default:
			r.Failed += n
			r.Rescued += rescued
			r.Reasons[reason] += n
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Failed > out[j].Failed })
	choices := make(map[string][]string)
	for i, key := range dims {
		values := make([]string, 0, len(options[i]))
		for value := range options[i] {
			values = append(values, value)
		}
		sort.Strings(values)
		choices[key] = values
	}
	return map[string]any{"rows": out, "options": choices, "since": s.since, "dropped": s.dropped.Load()}, nil
}
