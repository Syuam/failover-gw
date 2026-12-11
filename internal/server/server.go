package server

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/yourorg/failover-gw/internal/config"
	"github.com/yourorg/failover-gw/internal/failover"
	"github.com/yourorg/failover-gw/internal/metrics"
)

// New builds the gateway's HTTP surface.
func New(cfg *config.Config, eng *failover.Engine, reg *metrics.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", eng.ServeHTTP)
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) {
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
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":    "ok",
			"upstreams": eng.Health().Snapshot(time.Now()),
		})
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		reg.WriteProm(w)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
