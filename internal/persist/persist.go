package persist

import (
	"encoding/json"
	"log/slog"
	"time"
)

// Snapshot is the full persisted state of one gateway instance.
type Snapshot struct {
	Version int            `json:"version"`
	SavedAt int64          `json:"saved_at"`
	Health  []HealthState  `json:"health"`
	Sticky  []StickyState  `json:"sticky"`
	Stats   []StatsState   `json:"stats"`
}

// generic mirror types keep persist independent of failover internals
type HealthState struct {
	Name      string `json:"name"`
	Fails     int    `json:"fails"`
	CoolingMs int64  `json:"cooling_ms"`
}

type StickyState struct {
	Seed       uint64           `json:"seed"`
	Upstream   string           `json:"upstream"`
	HomeMs     int64            `json:"home_ms"`
	BetrayedMs map[string]int64 `json:"betrayed_ms"`
}

type StatsState struct {
	Name  string  `json:"name"`
	SR    float64 `json:"sr"`
	TTFT  float64 `json:"ttft"`
	N     uint64  `json:"n"`
	AgeMs int64   `json:"age_ms"`
}

// Flusher periodically snapshots state into Redis. Memory stays authoritative
// — a flush failure is logged once per occurrence and otherwise ignored.
type Flusher struct {
	client *Client
	key    string
	ttl    int
	log    *slog.Logger
	stop   chan struct{}
}

func NewFlusher(client *Client, keyPrefix string, ttlSeconds int, log *slog.Logger) *Flusher {
	return &Flusher{
		client: client,
		key:    keyPrefix + ":snapshot",
		ttl:    ttlSeconds,
		log:    log,
		stop:   make(chan struct{}),
	}
}

// Load reads the last snapshot, returning nil when none exists or Redis fails.
func (f *Flusher) Load() *Snapshot {
	raw, err := f.client.Get(f.key)
	if err != nil || raw == "" {
		return nil
	}
	var snap Snapshot
	if err := json.Unmarshal([]byte(raw), &snap); err != nil {
		return nil
	}
	return &snap
}

// Run flushes every interval until Stop. collect must be cheap and lock-safe.
func (f *Flusher) Run(interval time.Duration, collect func() *Snapshot) {
	go func() {
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-f.stop:
				return
			case <-tick.C:
				snap := collect()
				if snap == nil {
					continue
				}
				snap.SavedAt = time.Now().Unix()
				snap.Version = 1
				raw, err := json.Marshal(snap)
				if err != nil {
					continue
				}
				if err := f.client.SetEx(f.key, string(raw), f.ttl); err != nil && f.log != nil {
					f.log.Warn("state flush failed (continuing in-memory)", "err", err)
				}
			}
		}
	}()
}

func (f *Flusher) Stop() {
	select {
	case <-f.stop:
	default:
		close(f.stop)
	}
}
