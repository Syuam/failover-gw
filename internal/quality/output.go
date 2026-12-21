package quality

import (
	"context"
	"net/url"
)

// A legacy attempt has no count. Never infer deltas from elapsed time or
// count a downstream cancellation as evidence of an upstream stall.
const (
	outputSample  = `stream=1 AND output_count>0 AND reason<>'canceled'`
	secondSlow    = `(output_count>=2 AND second_limit_sec>0 AND second_ms>1000*second_limit_sec)`
	falseAlive    = `((second_limit_sec>0 AND heartbeat_ms>1000*second_limit_sec) OR (interrupted AND heartbeat_ms>0))`
	outputAnomaly = `(interrupted OR max_gap_ms>10000 OR ` + secondSlow + ` OR ` + falseAlive + `)`
)

// Counts retain exact numerators even for small samples. The second-delta
// denominator is Observed, not Streams; no censored waits enter its ranks.
type outputReport struct {
	Streams     int64    `json:"streams"`
	Observed    int64    `json:"observed"`
	Missing     int64    `json:"missing"`
	Interrupted int64    `json:"interrupted"`
	FalseAlive  int64    `json:"false_alive"`
	Slow        int64    `json:"slow"`
	Anomalies   int64    `json:"anomalies"`
	SecondMS    [3]int64 `json:"second_ms"` // nearest rank P50, P95, P99
	GapMS       [3]int64 `json:"gap_ms"`
	SecondOver  [4]int64 `json:"second_over"` // >5/10/15/30 s
	GapOver     [3]int64 `json:"gap_over"`    // >10/30/60 s
}

func (s *Store) outputStats(ctx context.Context, q url.Values, lo, hi int64) (any, error) {
	where, args := attemptFilter(q, lo, hi, outputSample)
	// Keep only the result in Go. SQLite can spill the two orderings to
	// disk; sort observed seconds first so the unobserved tail has no rank
	// in [1, observed]. Both distributions use the same read snapshot.
	row := s.db.QueryRowContext(ctx, `WITH ranked AS (
		SELECT output_count>=2 AS seen, second_ms AS sec_ms, max_gap_ms AS gap,
			interrupted, `+falseAlive+` AS fake, `+secondSlow+` AS slow, `+outputAnomaly+` AS anomaly,
			row_number() OVER (ORDER BY (output_count>=2) DESC, second_ms) AS sr,
			row_number() OVER (ORDER BY max_gap_ms) AS gr,
			count(*) OVER () AS n, count(*) FILTER (WHERE output_count>=2) OVER () AS m`+where+`
	) SELECT count(*), count(*) FILTER (WHERE seen), count(*) FILTER (WHERE NOT seen AND interrupted),
		count(*) FILTER (WHERE interrupted), count(*) FILTER (WHERE fake),
		count(*) FILTER (WHERE slow), count(*) FILTER (WHERE anomaly),
		coalesce(max(sec_ms) FILTER (WHERE sr=(50*m+99)/100),0),
		coalesce(max(sec_ms) FILTER (WHERE sr=(95*m+99)/100),0),
		coalesce(max(sec_ms) FILTER (WHERE sr=(99*m+99)/100),0),
		coalesce(max(gap) FILTER (WHERE gr=(50*n+99)/100),0),
		coalesce(max(gap) FILTER (WHERE gr=(95*n+99)/100),0),
		coalesce(max(gap) FILTER (WHERE gr=(99*n+99)/100),0),
		count(*) FILTER (WHERE seen AND sec_ms>5000), count(*) FILTER (WHERE seen AND sec_ms>10000),
		count(*) FILTER (WHERE seen AND sec_ms>15000), count(*) FILTER (WHERE seen AND sec_ms>30000),
		count(*) FILTER (WHERE gap>10000), count(*) FILTER (WHERE gap>30000), count(*) FILTER (WHERE gap>60000)
	FROM ranked`, args...)
	var r outputReport
	err := row.Scan(&r.Streams, &r.Observed, &r.Missing, &r.Interrupted, &r.FalseAlive, &r.Slow, &r.Anomalies,
		&r.SecondMS[0], &r.SecondMS[1], &r.SecondMS[2], &r.GapMS[0], &r.GapMS[1], &r.GapMS[2],
		&r.SecondOver[0], &r.SecondOver[1], &r.SecondOver[2], &r.SecondOver[3], &r.GapOver[0], &r.GapOver[1], &r.GapOver[2])
	return r, err
}
