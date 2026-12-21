package server

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Syuam/failover-gw/internal/failover"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/metrics"
)

// New builds the gateway's HTTP surface. When a master key is configured it
// protects every endpoint, including the operational ones: /healthz and
// /metrics expose upstream topology and failure state that a caller outside
// the trust boundary has no business reading.
func New(cfg *config.Config, eng *failover.Engine, reg *metrics.Registry) http.Handler {
	mux := http.NewServeMux()
	// CORS: the admin dashboard is a separate web app, so browsers need
	// explicit permission for cross-origin calls. Scoped to admin/ops
	// endpoints only — the completions path stays same-organization and
	// master_key still guards everything, so this widens nothing.
	cors := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next(w, r)
		}
	}
	mux.HandleFunc("POST /v1/chat/completions", eng.ServeHTTP)
	mux.HandleFunc("POST /v1/messages", eng.ServeHTTP)
	mux.HandleFunc("POST /v1/responses", eng.ServeHTTP)
	guard := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/admin/") {
				w.Header().Set("Cache-Control", "no-store")
				if cfg.MasterKey == "" {
					writeJSON(w, http.StatusForbidden, map[string]any{"error": "admin requires master_key"})
					return
				}
				r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
			}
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
	mux.HandleFunc("GET /healthz", cors(guard(func(w http.ResponseWriter, r *http.Request) {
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
	})))
	mux.HandleFunc("GET /metrics", guard(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		reg.WriteProm(w)
	}))

	mux.HandleFunc("GET /admin/api/windows", cors(guard(eng.AdminWindows)))
	mux.HandleFunc("PUT /admin/api/windows", cors(guard(eng.AdminWindows)))
	mux.HandleFunc("GET /admin/api/quality", cors(guard(eng.AdminQuality)))
	mux.HandleFunc("GET /admin/api/series", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"series": eng.AdminSeries(360)})
	})))
	mux.HandleFunc("GET /admin/api/chain", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("req")
		writeJSON(w, http.StatusOK, map[string]any{"chain": eng.AdminChain(id)})
	})))

	// key management CRUD
	mux.HandleFunc("GET /admin/api/keys", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"keys": eng.Keys().List()})
	})))
	mux.HandleFunc("POST /admin/api/keys", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Name string `json:"name"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Name == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "name required"})
			return
		}
		k, err := eng.Keys().Create(in.Name)
		if err != nil {
			keyError(w, err)
			return
		}
		// full token is shown exactly once, at creation
		writeJSON(w, http.StatusOK, map[string]any{"key": k})
	})))
	mux.HandleFunc("POST /admin/api/keys/update", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ID       string                            `json:"id"`
			Name     *string                           `json:"name"`
			Disabled *bool                             `json:"disabled"`
			Bindings []string                          `json:"bindings"`
			Models   map[string]failover.KeyModelScope `json:"models"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "id required"})
			return
		}
		err := eng.Keys().Update(in.ID, func(k *failover.APIKey) {
			if in.Name != nil {
				k.Name = *in.Name
			}
			if in.Disabled != nil {
				k.Disabled = *in.Disabled
			}
			if in.Bindings != nil {
				k.Bindings = in.Bindings
			}
			if in.Models != nil {
				k.Models = in.Models
			}
		})
		if err != nil {
			keyError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})))
	mux.HandleFunc("POST /admin/api/keys/breaker", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ID, Model, Upstream string
			Enabled             *bool
		}
		if json.NewDecoder(r.Body).Decode(&in) != nil || in.ID == "" || in.Model == "" || in.Upstream == "" || in.Enabled == nil {
			writeJSON(w, 400, map[string]any{"error": "missing breaker fields"})
			return
		}
		if err := eng.SetBreaker(in.ID, in.Model, in.Upstream, *in.Enabled); err != nil {
			if err == failover.ErrUnavailable {
				writeJSON(w, 409, map[string]any{"error": "route no longer available"})
				return
			}
			keyError(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"enabled": *in.Enabled})
	})))
	mux.HandleFunc("POST /admin/api/keys/attach", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		var in struct{ ID, Model, Upstream, Mapped string }
		if json.NewDecoder(r.Body).Decode(&in) != nil || in.ID == "" || in.Model == "" || in.Upstream == "" || in.Mapped == "" {
			writeJSON(w, 400, map[string]any{"error": "missing attachment fields"})
			return
		}
		if err := eng.Attach(in.ID, in.Model, in.Upstream, in.Mapped); err != nil {
			if err == failover.ErrUnavailable {
				writeJSON(w, 409, map[string]any{"error": "candidate no longer available"})
				return
			}
			keyError(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true})
	})))
	mux.HandleFunc("POST /admin/api/keys/delete", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "id required"})
			return
		}
		if err := eng.Keys().Delete(in.ID); err != nil {
			keyError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})))
	mux.HandleFunc("GET /admin/api/matrix", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"matrix": eng.AdminKeyMatrix()})
	})))

	// preflight answers for the admin subtree: Go's method patterns don't
	// match OPTIONS, so browsers' CORS probes need their own registration
	mux.HandleFunc("OPTIONS /admin/api/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
		w.WriteHeader(http.StatusNoContent)
	})

	// admin API: structured projections for the dashboard frontend
	mux.HandleFunc("GET /admin/api/upstreams", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"upstreams": eng.AdminUpstreams()})
	})))
	mux.HandleFunc("GET /admin/api/models", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"models": eng.AdminModels()})
	})))
	mux.HandleFunc("GET /admin/api/sticky", cors(guard(eng.StickyAdmin)))
	mux.HandleFunc("PUT /admin/api/sticky", cors(guard(eng.StickyAdmin)))
	mux.HandleFunc("GET /admin/api/events", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"events": eng.Events().Recent(200)})
	})))
	// live event stream (SSE) for the dashboard
	mux.HandleFunc("GET /admin/api/events/stream", cors(guard(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "streaming unsupported"})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)
		ch := eng.Events().Subscribe()
		defer eng.Events().Unsubscribe(ch)
		// greet with recent history so the client catches up
		for _, ev := range eng.Events().Recent(50) {
			writeSSEEvent(w, ev)
		}
		flusher.Flush()
		for {
			select {
			case ev := <-ch:
				writeSSEEvent(w, ev)
				flusher.Flush()
			case <-r.Context().Done():
				return
			case <-time.After(20 * time.Second):
				fmt.Fprintf(w, ": ping\n\n")
				flusher.Flush()
			}
		}
	})))
	return mux
}

func writeSSEEvent(w http.ResponseWriter, ev failover.Event) {
	payload, err := json.Marshal(ev)
	if err != nil {
		return
	}
	fmt.Fprintf(w, "data: %s\n\n", payload)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func keyError(w http.ResponseWriter, err error) {
	if err == failover.ErrKeyNotFound {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "key not found"})
		return
	}
	slog.Error("key mutation failed", "err", err)
	writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "key mutation failed"})
}
