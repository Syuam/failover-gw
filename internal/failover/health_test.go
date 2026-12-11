package failover

import (
	"testing"
	"time"
)

func TestHealthBackoff(t *testing.T) {
	h := NewHealth(100*time.Millisecond, 400*time.Millisecond, time.Minute)
	now := time.Now()

	if ok, cooling := h.Admit("a", now); !ok || cooling {
		t.Fatal("fresh upstream must be admitted")
	}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 400 * time.Millisecond}
	for i, w := range want {
		if got := h.Fail("a", now); got != w {
			t.Fatalf("failure %d cooldown = %v, want %v", i+1, got, w)
		}
		if ok, cooling := h.Admit("a", now); ok || !cooling {
			t.Fatalf("failure %d: upstream must be cooling", i+1)
		}
	}
	if ok, _ := h.Admit("a", now.Add(401*time.Millisecond)); !ok {
		t.Fatal("upstream must be admitted after cooldown")
	}
	h.Success("a")
	if ok, cooling := h.Admit("a", now); !ok || cooling {
		t.Fatal("success must clear cooldown")
	}
}

func TestHealthIsolatedPerUpstream(t *testing.T) {
	h := NewHealth(time.Minute, time.Minute, time.Minute)
	now := time.Now()
	h.Fail("a", now)
	if _, cooling := h.Admit("b", now); cooling {
		t.Fatal("upstream b must not inherit a's cooldown")
	}
}
