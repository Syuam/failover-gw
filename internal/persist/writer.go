package persist

import (
	"github.com/Syuam/failover-gw/internal/failover"
	"encoding/json"
	"log/slog"
	"time"
)

// Writer implements the engine's StateWriter against the Redis store with
// fire-and-log semantics: a dead Redis never blocks or breaks traffic, it
// merely degrades persistence until the next successful write.
type Writer struct {
	store *Store
	log   *slog.Logger
}

func NewWriter(store *Store, log *slog.Logger) *Writer {
	return &Writer{store: store, log: log}
}

func (w *Writer) warn(op string, err error) {
	if err != nil && w.log != nil {
		w.log.Warn("state write-through failed (continuing in-memory)", "op", op, "err", err)
	}
}

func (w *Writer) WriteHealthFail(upstream string, fails int, coolingUntil time.Time, ttl time.Duration) {
	raw, _ := w.store.c.Get(w.store.healthKey(upstream))
	var st HealthState
	if raw != "" {
		_ = json.Unmarshal([]byte(raw), &st)
	}
	st.Fails++
	st.ProbeSince = 0
	st.UntilMs = coolingUntil.UnixMilli()
	if fails > st.Fails {
		st.Fails = fails
	}
	buf, _ := json.Marshal(st)
	w.warn("health_fail", w.store.c.SetEx(w.store.healthKey(upstream), string(buf), int(ttl.Seconds())))
}

func (w *Writer) WriteHealthSuccess(upstream string) {
	_, err := w.store.c.Do("DEL", w.store.healthKey(upstream))
	w.warn("health_success", err)
}

func (w *Writer) WriteStickyHome(seed uint64, upstream string, ttl time.Duration) {
	w.warn("sticky_home", w.store.StickyUpdate(seed, "home", upstream, 0, ttl))
}

func (w *Writer) WriteStickyBetray(seed uint64, upstream string, expiresAt time.Time, ttl time.Duration) {
	w.warn("sticky_betray", w.store.StickyUpdate(seed, "betray", upstream, expiresAt.UnixMilli(), ttl))
}

func (w *Writer) WriteStickyForgive(seed uint64, upstream string, ttl time.Duration) {
	w.warn("sticky_forgive", w.store.StickyUpdate(seed, "forgive", upstream, 0, ttl))
}

func (w *Writer) WriteKey(k failover.KeyExport) {
	buf, _ := json.Marshal(k)
	w.warn("key", w.store.c.SetEx(w.store.key("key", k.ID), string(buf), 365*24*3600))
}

func (w *Writer) DeleteKey(id string) {
	_, err := w.store.c.Do("DEL", w.store.key("key", id))
	w.warn("key_delete", err)
}

func (w *Writer) WriteStats(upstream string, sr, ttft float64, n uint64, lastObs time.Time, ttl time.Duration) {
	st := &StatsState{SR: sr, TTFT: ttft, N: n, LastObs: lastObs.UnixMilli()}
	w.warn("stats", w.store.StatsWrite(upstream, st, ttl))
}
