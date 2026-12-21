package persist

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/Syuam/failover-gw/internal/failover"
	_ "github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed"
)

// SQLite owns one local key database. Exclusive locking prevents two
// gateways with divergent in-memory authorization caches sharing the file.
type SQLite struct{ db *sql.DB }

func OpenSQLite(path string) (*SQLite, error) {
	if path == "" || path == ":memory:" || strings.HasPrefix(path, "file:") {
		return nil, errors.New("expected a local database filename")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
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
	for _, q := range []string{
		"PRAGMA busy_timeout=1000",
		"PRAGMA locking_mode=EXCLUSIVE",
		"PRAGMA synchronous=FULL",
		`CREATE TABLE IF NOT EXISTS api_keys (id TEXT PRIMARY KEY NOT NULL, config TEXT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS metadata (name TEXT PRIMARY KEY NOT NULL)`,
		`BEGIN EXCLUSIVE`, `COMMIT`,
	} {
		if _, err = db.Exec(q); err != nil {
			db.Close()
			return nil, err
		}
	}
	return &SQLite{db}, nil
}
func (s *SQLite) Close() error { return s.db.Close() }
func (s *SQLite) LoadKeys() ([]failover.APIKey, error) {
	rows, err := s.db.Query("SELECT id, config FROM api_keys")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []failover.APIKey
	for rows.Next() {
		var id string
		var raw []byte
		var k failover.APIKey
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, err
		}
		if json.Unmarshal(raw, &k) != nil || id != k.ID || !strings.HasPrefix(id, "kid-") || k.CreatedAt.IsZero() {
			return nil, errors.New("invalid stored key configuration")
		}
		out = append(out, k)
	}
	return out, rows.Err()
}
func (s *SQLite) SaveKey(k failover.APIKey) error {
	raw, err := json.Marshal(k)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(`INSERT INTO api_keys(id,config) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET config=excluded.config`, k.ID, string(raw))
	return err
}
func (s *SQLite) DeleteKey(id string) error {
	_, err := s.db.Exec("DELETE FROM api_keys WHERE id=?", id)
	return err
}

// Initialize seals the migration decision even for an empty store. Deleting
// the last credential must never cause stale Redis keys to reappear.
func (s *SQLite) Initialize(legacy func() ([]failover.APIKey, error)) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var ready bool
	if err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM metadata WHERE name='initialized')`).Scan(&ready); err != nil {
		return err
	}
	if ready {
		if legacy != nil {
			return errors.New("import requires a fresh database")
		}
		return nil
	}
	if legacy != nil {
		keys, err := legacy()
		if err != nil {
			return err
		}
		for _, k := range keys {
			k.Disabled = true
			raw, err := json.Marshal(k)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(`INSERT INTO api_keys(id,config) VALUES(?,?)`, k.ID, string(raw)); err != nil {
				return err
			}
		}
	}
	if _, err = tx.Exec(`INSERT INTO metadata VALUES('initialized')`); err != nil {
		return err
	}
	return tx.Commit()
}
