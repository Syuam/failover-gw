package failover

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
)

func admissionFixture() *Engine {
	return &Engine{cfg: &config.Config{AdmissionUnits: 49, LargeConcurrency: 2, AdmissionQueue: 1, AdmissionWait: config.Duration(time.Second)}}
}

func waitQueued(t *testing.T, e *Engine) {
	t.Helper()
	end := time.Now().Add(time.Second)
	for time.Now().Before(end) {
		e.gate.mu.Lock()
		n := len(e.gate.queue)
		e.gate.mu.Unlock()
		if n == 1 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("not queued")
}

func assertEmptyGate(t *testing.T, e *Engine) {
	t.Helper()
	e.gate.mu.Lock()
	defer e.gate.mu.Unlock()
	if e.gate.units != 0 || e.gate.large != 0 || len(e.gate.queue) != 0 {
		t.Fatalf("leaked: %+v", &e.gate)
	}
}

func TestAdmissionMixed(t *testing.T) {
	e := admissionFixture()
	ctx := context.Background()
	a, b := e.acquire(ctx, -1), e.acquire(ctx, largeThreshold+1)
	if a == nil || b == nil {
		t.Fatal("two large requests should fit")
	}
	done := make(chan *reservation, 1)
	go func() { done <- e.acquire(ctx, -1) }()
	waitQueued(t, e)
	if e.acquire(ctx, -1) != nil {
		t.Fatal("queue exceeded")
	}
	s := e.acquire(ctx, 256<<10)
	if s == nil || e.acquire(ctx, 1) != nil {
		t.Fatal("weighted limit")
	}
	e.release(s)
	e.shrink(a, 1, 0)
	c := <-done
	if c == nil {
		t.Fatal("queued request not granted on shrink")
	}
	e.release(a)
	e.release(b)
	e.release(c)
	assertEmptyGate(t, e)
}

func TestAdmissionCancelRace(t *testing.T) {
	e := admissionFixture()
	e.cfg.LargeConcurrency = 1
	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		a := e.acquire(ctx, -1)
		done := make(chan *reservation, 1)
		go func() { done <- e.acquire(ctx, -1) }()
		waitQueued(t, e)
		cancel()
		e.release(a)
		if r := <-done; r != nil {
			t.Fatal("granted cancelled waiter")
		}
		assertEmptyGate(t, e)
	}
}

func TestAdmissionWaitAndError(t *testing.T) {
	e := admissionFixture()
	e.cfg.AdmissionWait = config.Duration(15 * time.Millisecond)
	e.cfg.LargeConcurrency = 0
	ctx := context.Background()
	a := e.acquire(ctx, -1)
	start := time.Now()
	if e.acquire(ctx, -1) != nil || time.Since(start) < 15*time.Millisecond {
		t.Fatal("wait deadline ignored")
	}
	e.release(a)
	assertEmptyGate(t, e)
	w := httptest.NewRecorder()
	capacityError(w)
	if w.Code != 503 || w.Header().Get("Retry-After") != "2" || !strings.Contains(w.Body.String(), `"code":"gateway_capacity_exceeded"`) {
		t.Fatal(w)
	}
}
