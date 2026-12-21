package failover

import (
	"github.com/Syuam/failover-gw/internal/config"
	"slices"
	"testing"
	"time"
)

func TestAttachScoped(t *testing.T) {
	cfg := testConfig(t, "http://example.invalid", "http://example.invalid", time.Second, time.Second)
	cfg.Models = map[string][]config.Target{
		"m-high": {{Upstream: "a", Model: "m", Priority: 5}},
		"m":      {{Upstream: "b", Model: "m"}, {Upstream: "a", Model: "m"}},
		"other":  {{Upstream: "a", Model: "other"}, {Upstream: "b", Model: "other"}},
	}
	cfg.Inactive = map[string][]config.Target{"m-high": {{Upstream: "off", Model: "m"}}}
	e := newTestEngine(t, cfg)
	key, err := e.keys.Create("group")
	if err != nil {
		t.Fatal(err)
	}
	if err = e.keys.Update(key.ID, func(k *APIKey) {
		k.Bindings = []string{"a"}
		k.Models = map[string]KeyModelScope{"m-high": {PriorityOverride: map[string]int{"a": 0}}, "other": {}}
	}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][3]string{{"m-high", "off", "m"}, {"m-high", "b", "bad"}, {"m", "b", "m"}} {
		if e.Attach(key.ID, bad[0], bad[1], bad[2]) != ErrUnavailable {
			t.Fatal(bad)
		}
	}
	for range 2 {
		if err = e.Attach(key.ID, "m-high", "b", "m"); err != nil {
			t.Fatal(err)
		}
	}
	k, _ := e.keys.Get(KeyHandle(key.ID))
	sc := k.Models["m-high"]
	if !slices.Equal(k.Bindings, []string{"a", "b"}) || !slices.Equal(k.Models["other"].Upstreams, []string{"a"}) || sc.PriorityOverride["b"] != -1 || len(sc.Upstreams) != 2 {
		t.Fatalf("unexpected scope %+v", k)
	}
	if len(e.withAttached("m-high", cfg.Targets("m-high"), sc)) != 2 || len(cfg.Targets("m-high")) != 1 {
		t.Fatal("candidate did not stay local")
	}
	if err = e.Attach(key.ID, "other", "b", "other"); err != nil {
		t.Fatal(err)
	}
	k, _ = e.keys.Get(KeyHandle(key.ID))
	if len(k.Models["other"].Upstreams) != 2 || k.Models["m-high"].Attached["b"] != "m" {
		t.Fatal("lost attachment")
	}
}
