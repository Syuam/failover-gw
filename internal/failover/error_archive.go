package failover

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// Private evidence only. No admin HTTP route, request bodies or auth headers.
const maxErrorBytes = 1 << 20
const errorRetention = 7 * 24 * time.Hour

func (e *Engine) OpenErrorArchive(path string) (func() error, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = f.Chmod(0600); err != nil {
		f.Close()
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	for _, q := range []string{`PRAGMA busy_timeout=100`, `PRAGMA max_page_count=65536`, `PRAGMA secure_delete=ON`, `PRAGMA cache_size=-1024`,
		`CREATE TABLE IF NOT EXISTS upstream_errors(id INTEGER PRIMARY KEY,at_ms INTEGER NOT NULL,req TEXT NOT NULL,hop INTEGER NOT NULL,channel TEXT NOT NULL,group_name TEXT NOT NULL,model TEXT NOT NULL,status INTEGER NOT NULL,elapsed_ms INTEGER NOT NULL,client_request_id TEXT,upstream_request_id TEXT,body BLOB, truncated INTEGER NOT NULL,read_error INTEGER NOT NULL,transport_error TEXT)`,
		`CREATE INDEX IF NOT EXISTS errors_by_req ON upstream_errors(req,hop)`, `CREATE INDEX IF NOT EXISTS errors_by_time ON upstream_errors(at_ms)`} {
		if _, err = db.Exec(q); err != nil {
			db.Close()
			return nil, err
		}
	}
	e.errorDB = db
	e.PruneErrors()
	return db.Close, nil
}

func (e *Engine) PruneErrors() {
	if e.errorDB == nil {
		return
	}
	// Reclaim old records first when approaching the 256 MiB storage budget.
	if _, err := e.errorDB.Exec(`DELETE FROM upstream_errors WHERE id IN (SELECT id FROM upstream_errors ORDER BY id LIMIT (SELECT CASE WHEN (SELECT page_count FROM pragma_page_count)-(SELECT freelist_count FROM pragma_freelist_count)>57344 THEN max(1,count(*)/8) ELSE 0 END FROM upstream_errors))`); err != nil {
		e.log.Warn("upstream archive size cleanup failed")
	}
	if _, err := e.errorDB.Exec(`DELETE FROM upstream_errors WHERE at_ms < ?`, time.Now().Add(-errorRetention).UnixMilli()); err != nil {
		e.log.Warn("upstream archive retention failed")
	}
}

func boundedID(h http.Header) string {
	for _, k := range []string{"X-Request-ID", "Request-ID"} {
		if v := h.Get(k); v != "" && len(v) <= 256 {
			return v
		}
	}
	return ""
}

// Bound both the time spent waiting on a rejected hop and the evidence size.
// Do not put the body or raw supplier error in the ordinary service journal.
func (e *Engine) archiveFailure(chain *auditChain, cand candidate, r *http.Request, resp *http.Response, cause error, start time.Time, cancel context.CancelCauseFunc) {
	if e.errorDB == nil || chain == nil {
		return
	}
	var body []byte
	var status int
	var upstreamID, transport string
	var truncated, readFailed bool
	if resp != nil {
		status = resp.StatusCode
		upstreamID = boundedID(resp.Header)
		if cause == nil {
			timer := time.AfterFunc(750*time.Millisecond, func() { cancel(context.DeadlineExceeded) })
			var err error
			body, err = io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes+1))
			timer.Stop()
			readFailed = err != nil
			truncated = readFailed || len(body) > maxErrorBytes
			if len(body) > maxErrorBytes {
				body = body[:maxErrorBytes]
			}
		}
	}
	if cause != nil {
		transport = cause.Error()
	}
	ctx, stop := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer stop()
	_, err := e.errorDB.ExecContext(ctx, `INSERT INTO upstream_errors(at_ms,req,hop,channel,group_name,model,status,elapsed_ms,client_request_id,upstream_request_id,body,truncated,read_error,transport_error) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, start.UnixMilli(), chain.id, len(chain.rows)+1, cand.up.Name, chain.group, chain.model, status, time.Since(start).Milliseconds(), boundedID(r.Header), upstreamID, body, truncated, readFailed, transport)
	if err != nil {
		e.log.Error("upstream archive write failed", "req", chain.id, "status", status, "timeout", errors.Is(err, context.DeadlineExceeded))
	} else if truncated {
		e.log.Warn("upstream archive partial", "req", chain.id, "status", status, "bytes", len(body))
	}
}
