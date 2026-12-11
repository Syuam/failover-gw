package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/failover"
	"github.com/Syuam/failover-gw/internal/metrics"
)

func testServer(t *testing.T, masterKey string) http.Handler {
	t.Helper()
	cfg := &config.Config{
		Listen:          ":0",
		MasterKey:       masterKey,
		Window:          config.Duration(time.Second),
		NonStreamWindow: config.Duration(time.Second),
		OrderTimeout:    config.Duration(time.Second),
		CooldownBase:    config.Duration(time.Second),
		CooldownMax:     config.Duration(time.Second),
		Upstreams:       []config.Upstream{{Name: "a", Kind: "openai", BaseURL: "http://127.0.0.1:1"}},
		Models:          map[string][]config.Target{"m": {{Upstream: "a", Model: "m"}}},
	}
	health := failover.NewHealth(time.Second, time.Second, time.Minute)
	reg := metrics.New()
	reg.Inc("test_total", "test counter")
	return New(cfg, failover.NewEngine(cfg, nil, health, reg, nil), reg)
}

func TestModelsAndHealth(t *testing.T) {
	h := testServer(t, "")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("models status = %d", rec.Code)
	}
	var models struct {
		Data []struct{ ID string } `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &models); err != nil || len(models.Data) != 1 || models.Data[0].ID != "m" {
		t.Fatalf("models body = %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"ok"`) {
		t.Fatalf("healthz = %d %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "test_total 1") {
		t.Fatalf("metrics = %s", rec.Body.String())
	}
}

func TestMasterKeyRequired(t *testing.T) {
	h := testServer(t, "secret")
	body := `{"model":"m","messages":[]}`

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("without key status = %d, want 401", rec.Code)
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer secret")
	h.ServeHTTP(rec, req)
	if rec.Code == http.StatusUnauthorized {
		t.Fatal("with key must not be rejected as unauthorized")
	}
}
