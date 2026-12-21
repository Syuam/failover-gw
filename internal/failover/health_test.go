package failover

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func observeTest(t *testing.T, h *Health, key string, now time.Time, good bool) transition {
	t.Helper()
	tok, ok := h.begin(key, now, false)
	if !ok {
		t.Fatal("unexpected rejection", key)
	}
	return h.finish(tok, now, good, false)
}
func tripForTest(t *testing.T, h *Health, k string, n time.Time) transition {
	t.Helper()
	for i := 0; i < 4; i++ {
		if observeTest(t, h, k, n, false).cooldown != 0 {
			t.Fatal("early trip")
		}
	}
	v := observeTest(t, h, k, n, false)
	if v.cooldown == 0 {
		t.Fatal("no trip")
	}
	return v
}
func TestHealthBackoff(t *testing.T) {
	n := time.Now()
	h := NewHealth(0, 0, 0)
	v := tripForTest(t, h, "a", n)
	for i, sec := range []int{10, 20, 40, 60, 60} {
		if i > 0 {
			v = observeTest(t, h, "a", n, false)
		}
		if v.cooldown != time.Duration(sec)*time.Second {
			t.Fatal(i, v)
		}
		if ok, _ := h.Admit("a", n); ok {
			t.Fatal("admitted")
		}
		if ok, _ := h.Admit("b", n); !ok {
			t.Fatal("cross-key block")
		}
		n = n.Add(v.cooldown)
	}
	for i := 1; i <= 3; i++ {
		if observeTest(t, h, "a", n, true).recovered != (i == 3) {
			t.Fatal(i)
		}
	}
	if len(h.Export(n)) != 0 {
		t.Fatal("not cleared")
	}
}
func TestHealthWindow(t *testing.T) {
	n := time.Now()
	h := NewHealth(0, 0, 0)
	for i := 0; i < 100; i++ {
		observeTest(t, h, "a", n, true)
	}
	tripForTest(t, h, "a", n) // even when ratio < 50%
	tripForTest(t, h, "expired", n.Add(31*time.Second))
	for i := 0; i < 20; i++ {
		v := observeTest(t, h, "b", n, i%2 == 1)
		if (v.cooldown > 0) != (i == 19) {
			t.Fatal(i, v)
		}
	}
	for i := 0; i < 4; i++ {
		observeTest(t, h, "c", n, false)
	}
	tok, _ := h.begin("c", n, false)
	h.finish(tok, n, false, true)
	if observeTest(t, h, "c", n.Add(31*time.Second), false).cooldown == 0 {
		t.Fatal("lost cross-window failures")
	}
}
func TestHealthConcurrent2000(t *testing.T) {
	h := NewHealth(0, 0, 0)
	n := time.Now()
	var tickets [2000]healthTicket
	for i := range tickets {
		tickets[i], _ = h.begin("a", n, false)
	}
	for i := 0; i < 5; i++ {
		if (h.finish(tickets[i], n, false, false).cooldown > 0) != (i == 4) {
			t.Fatal(i)
		}
	}
	var wg sync.WaitGroup
	var wins atomic.Int32
	var winner healthTicket
	for i := 0; i < 2000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if tok, ok := h.begin("a", n, true); ok {
				if wins.Add(1) == 1 {
					winner = tok
				}
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatal(wins.Load())
	}
	h.finish(winner, n, false, false)
	if _, ok := h.begin("a", n, true); ok {
		t.Fatal("early retry storm")
	}
	n = n.Add(10 * time.Second)
	for i := 0; i < 3; i++ {
		observeTest(t, h, "a", n, true)
	}
	observeTest(t, h, "a", n, true)
	for _, tok := range tickets[5:] {
		wg.Add(1)
		go func() { defer wg.Done(); h.finish(tok, n, false, false) }()
	}
	wg.Wait()
	if len(h.Export(n)) != 0 {
		t.Fatal("stale errors tripped")
	}
}
func TestHealthProbeTimeoutAndImport(t *testing.T) {
	h := NewHealth(0, 0, time.Minute)
	n := time.Now()
	h.Import([]HealthExport{{Name: "a", Fails: 3, CoolingMs: 120000}}, n)
	n = n.Add(time.Minute)
	first, ok := h.begin("a", n, false)
	if !ok {
		t.Fatal("old cooldown not capped")
	}
	if _, ok = h.begin("a", n, false); ok {
		t.Fatal("parallel probe")
	}
	n = n.Add(time.Minute)
	second, ok := h.begin("a", n, false)
	if !ok {
		t.Fatal("leaked slot")
	}
	h.finish(first, n, false, false)
	h.finish(second, n, false, true)
	observeTest(t, h, "a", n, true)
	if observeTest(t, h, "a", n, false).cooldown != time.Minute {
		t.Fatal("backoff reset early")
	}
}
