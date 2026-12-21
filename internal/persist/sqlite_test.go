package persist

import (
	"github.com/Syuam/failover-gw/internal/failover"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSQLiteMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if info, err := os.Stat(path); err != nil || info.Mode().Perm()&0077 != 0 {
		t.Fatal("unsafe database permissions")
	}
	k := failover.APIKey{ID: failover.KeyHandle("legacy"), CreatedAt: time.Now()}
	if s.Initialize(func() ([]failover.APIKey, error) { return []failover.APIKey{k, k}, nil }) == nil {
		t.Fatal("duplicate not rejected")
	}
	if rows, err := s.LoadKeys(); err != nil || len(rows) != 0 {
		t.Fatal("partial migration")
	}
	load := func() ([]failover.APIKey, error) { return []failover.APIKey{k}, nil }
	if err := s.Initialize(load); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.LoadKeys(); err != nil || len(rows) != 1 || !rows[0].Disabled {
		t.Fatal("legacy keys must be quarantined")
	}
	if err := s.DeleteKey(k.ID); err != nil {
		t.Fatal(err)
	}
	if s.Initialize(load) == nil {
		t.Fatal("reimported deleted keys")
	}
	if _, err = s.db.Exec(`INSERT INTO api_keys VALUES('bad','{')`); err != nil {
		t.Fatal(err)
	}
	if _, err = s.LoadKeys(); err == nil {
		t.Fatal("bad row ignored")
	}
}
