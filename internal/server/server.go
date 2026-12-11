package server

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/failover"
	"github.com/Syuam/failover-gw/internal/metrics"
)

// New builds the gateway's HTTP surface. When a master key is configured it
// protects every endpoint, including the operational ones: /healthz and
// /metrics expose upstream topology and failure state that a caller outside
// the trust boundary has no business reading.
func New(cfg *config.Config, eng *failover.Engine, reg *metrics.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", eng.ServeHTTP)
	guard := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if cfg.MasterKey != "" {
				got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
				if subtle.ConstantTimeCompare([]byte(got), []byte(cfg.MasterKey)) != 1 {
					writeJSON(w, http.StatusUnauthorized, map[string]any{
						"error": map[string]any{"message": "invalid gateway key", "type": "failover_error"},
					})
					return
				}
			}
			next(w, r)
		}
	}
	mux.HandleFunc("GET /v1/models", guard(func(w http.ResponseWriter, r *http.Request) {
		type model struct {
			ID      string `json:"id"`
			Object  string `json:"object"`
			OwnedBy string `json:"owned_by"`
		}
		out := struct {
			Object string  `json:"object"`
			Data   []model `json:"data"`
		}{Object: "list"}
		for _, name := range cfg.ModelNames() {
			out.Data = append(out.Data, model{ID: name, Object: "model", OwnedBy: "failover-gw"})
		}
		writeJSON(w, http.StatusOK, out)
	}))
	mux.HandleFunc("GET /healthz", guard(func(w http.ResponseWriter, r *http.Request) {
		states := eng.Health().Snapshot(time.Now())
		for _, u := range cfg.Upstreams {
			if _, known := states[u.Name]; !known {
				states[u.Name] = "ok"
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":    "ok",
			"upstreams": states,
		})
	}))
	mux.HandleFunc("GET /metrics", guard(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		reg.WriteProm(w)
	}))
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
