package failover

import (
	"context"
	"time"
)

// HomeStore shares only the last successfully delivered channel. A node's
// cooldowns, reliability scores and conversation failures never leave it.
type HomeStore interface {
	Lookup(context.Context, uint64) (string, error)
	Remember(context.Context, uint64, string, time.Duration) error
}

// SetHomeStore is called before the engine is published.
func (e *Engine) SetHomeStore(store HomeStore) { e.homes = store }

const homeTimeout = 150 * time.Millisecond

func (e *Engine) homeMetric(result string) {
	e.metrics.Inc("failover_shared_home_total", "Shared session home operations", "result", result)
}

func (e *Engine) routingHome(ctx context.Context, seed uint64) string {
	if seed == 0 {
		return ""
	}
	if e.homes != nil {
		ctx, cancel := context.WithTimeout(ctx, homeTimeout)
		defer cancel()
		home, err := e.homes.Lookup(ctx, seed)
		if err == nil {
			if home == "" {
				e.homeMetric("miss")
			} else {
				e.homeMetric("hit")
			}
			return home
		}
		e.homeMetric("read_error")
	}
	return e.sticky.home(seed, time.Now())
}

func (e *Engine) rememberHome(seed uint64, channel string) {
	e.sticky.record(seed, channel, time.Now())
	if e.homes == nil || seed == 0 {
		return
	}
	// A client may disconnect immediately after receiving the terminal frame.
	ctx, cancel := context.WithTimeout(context.Background(), homeTimeout)
	defer cancel()
	if err := e.homes.Remember(ctx, seed, channel, e.cfg.StickyTTL.D()); err != nil {
		e.homeMetric("write_error")
		return
	}
	e.homeMetric("write")
}
