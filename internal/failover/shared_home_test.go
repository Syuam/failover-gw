package failover

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
)

type testHomes struct {
	key           uint64
	channel       string
	ttl           time.Duration
	offline       bool
	reads, writes int
}

func (s *testHomes) Lookup(ctx context.Context, key uint64) (string, error) {
	s.reads++
	if s.offline {
		return "", errors.New("offline")
	}
	if key != s.key {
		return "", nil
	}
	return s.channel, nil
}
func (s *testHomes) Remember(ctx context.Context, key uint64, channel string, ttl time.Duration) error {
	s.writes++
	if s.offline {
		return errors.New("offline")
	}
	s.key, s.channel, s.ttl = key, channel, ttl
	return nil
}
func TestSharedHomeLocalHealth(t *testing.T) {
	var ac, bc atomic.Int32
	a := sseUpstream(t, &ac, "a")
	defer a.Close()
	b := sseUpstream(t, &bc, "b")
	defer b.Close()
	cfg := testConfig(t, a.URL, b.URL, time.Second, time.Second)
	cfg.StickyTTL = config.Duration(30 * time.Minute)
	cfg.StickyMargin = 1
	cfg.CooldownBase = config.Duration(time.Minute)
	one := newTestEngine(t, cfg)
	two := newTestEngine(t, cfg)
	store := &testHomes{}
	one.SetHomeStore(store)
	two.SetHomeStore(store)
	check := func(e *Engine, want string) {
		t.Helper()
		r := doRequest(t, e, true)
		if r.Code != 200 || r.Header().Get("X-Failover-Upstream") != want {
			t.Fatalf("wanted %s, got %d %s", want, r.Code, r.Header().Get("X-Failover-Upstream"))
		}
	}
	key := one.scopedHealth(cfg.Models["m"][0], "", "m")
	tripForTest(t, one.health, key, time.Now())
	check(one, "b")
	if store.ttl != 30*time.Minute || store.key == 0 {
		t.Fatal("missing scoped shared record")
	}
	if ok, _ := two.health.Admit(key, time.Now()); !ok {
		t.Fatal("cooldown leaked")
	}
	check(two, "b") // shared home beats the normal priority on another engine
	store.offline = true
	check(two, "b") // last local success survives an outage
	store.offline = false
	store.channel = ""
	check(two, "a") // authoritative expiry
	check(one, "b") // shared a cannot bypass local cooldown
	two.sticky.betray(store.key, "b", time.Now())
	check(two, "a")
	two.sticky.control.disabled.Store(true)
	reads, writes := store.reads, store.writes
	check(two, "a")
	if store.reads != reads || store.writes != writes {
		t.Fatal("disabled affinity contacted Redis")
	}
	n, err := one.Reconfigure(cfg)
	if err != nil || n.homes != store {
		t.Fatalf("reload lost shared homes: %v", err)
	}
}
