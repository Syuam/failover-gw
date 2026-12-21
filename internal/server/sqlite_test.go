package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/failover"
	"github.com/Syuam/failover-gw/internal/metrics"
	"github.com/Syuam/failover-gw/internal/persist"
)

func TestKeyLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	var db *persist.SQLite
	var h http.Handler
	restart := func() {
		if db != nil {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		}
		var err error
		db, err = persist.OpenSQLite(path)
		if err != nil {
			t.Fatal(err)
		}
		if err = db.Initialize(nil); err != nil {
			t.Fatal(err)
		}
		cfg := &config.Config{MasterKey: "master", Models: map[string][]config.Target{"other": {{Upstream: "x"}}}}
		reg := metrics.New()
		eng := failover.NewEngine(cfg, nil, failover.NewHealth(time.Second, time.Minute, time.Minute), reg, nil)
		if err = eng.UseKeyDB(db); err != nil {
			t.Fatal(err)
		}
		h = New(cfg, eng, reg)
	}
	restart()
	defer func() { db.Close() }()
	call := func(path, auth, body string, status int) string {
		t.Helper()
		method := "POST"
		if body == "" {
			method = "GET"
		}
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+auth)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s: got %d want %d", path, w.Code, status)
		}
		return w.Body.String()
	}
	const keys = "/admin/api/keys"
	const chat = "/v1/chat/completions"
	const req = `{"model":"other"}`
	var created struct{ Key failover.APIKey }
	if err := json.Unmarshal([]byte(call(keys, "master", `{"name":"客户"}`, 200)), &created); err != nil {
		t.Fatal(err)
	}
	token := created.Key.ID
	id := failover.KeyHandle(token)
	patch := `{"id":"` + id + `"`
	call(keys+"/update", "master", patch+`,"name":"新名","bindings":["x"],"models":{"m":{"upstreams":["x"],"priority_override":{"x":7}}}}`, 200)
	restart()
	list := call(keys, "master", "", 200)
	if strings.Contains(list, token) || !strings.Contains(list, id) || !strings.Contains(list, `"x":7`) || !strings.Contains(list, "新名") || !strings.Contains(list, `"bindings":["x"]`) || !strings.Contains(list, `"upstreams":["x"]`) {
		t.Fatal("wrong persisted scope or leaked token")
	}
	call(chat, id, req, 401)
	call(chat, token, req, 403)
	call(keys+"/update", "master", patch+`,"disabled":true}`, 200)
	restart()
	call(chat, token, req, 401)
	disabledList := call(keys, "master", "", 200)
	db.Close()
	call(keys+"/update", "master", patch+`,"disabled":false}`, 500)
	call(chat, token, req, 401)
	call(keys+"/delete", "master", patch+`}`, 500)
	call(keys, "master", `{"name":"bad"}`, 500)
	if call(keys, "master", "", 200) != disabledList {
		t.Fatal("failed write changed memory")
	}
	restart()
	call(keys+"/delete", "master", patch+`}`, 200)
	restart()
	if !strings.Contains(call(keys, "master", "", 200), `"keys":[]`) {
		t.Fatal("deleted key restored")
	}
}

func TestAdminRequiresMaster(t *testing.T) {
	h := testServer(t, "")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/admin/api/keys", nil))
	if w.Code != http.StatusForbidden {
		t.Fatal(w.Code)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("OPTIONS", "/admin/api/keys/update", nil))
	if !strings.Contains(w.Header().Get("Access-Control-Allow-Methods"), "POST") {
		t.Fatal("POST preflight denied")
	}
}
