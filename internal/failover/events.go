package failover

import (
	"sync"
	"time"
)

// Event is one observable decision inside the engine: a hop outcome, a
// failover, a cooldown transition. The dashboard renders these live.
type Event struct {
	At       time.Time `json:"at"`
	Kind     string    `json:"kind"` // hop_start, hop_end, delivered, failed, cooling, probe
	Upstream string    `json:"upstream,omitempty"`
	Model    string    `json:"model,omitempty"`
	Outcome  string    `json:"outcome,omitempty"`
	Status   int       `json:"status,omitempty"`
	Elapsed  float64   `json:"elapsed_ms,omitempty"`
	Detail   string    `json:"detail,omitempty"`
	Req      string    `json:"req,omitempty"` // correlation id linking one request's hop chain
}

// eventLog is a small ring buffer of recent events. It is deliberately
// unauthenticated-looking but only exposed behind the master key like
// everything else.
type eventLog struct {
	mu   sync.Mutex
	ring []Event
	cap  int
	head int
	n    int
	subs map[chan Event]struct{}
}

func newEventLog(cap int) *eventLog {
	if cap <= 0 {
		cap = 512
	}
	return &eventLog{ring: make([]Event, cap), cap: cap, subs: map[chan Event]struct{}{}}
}

func (l *eventLog) add(ev Event) {
	l.mu.Lock()
	l.ring[l.head] = ev
	l.head = (l.head + 1) % l.cap
	if l.n < l.cap {
		l.n++
	}
	subs := make([]chan Event, 0, len(l.subs))
	for ch := range l.subs {
		subs = append(subs, ch)
	}
	l.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- ev:
		default: // slow consumer: drop rather than block the hot path
		}
	}
}

// recent returns events oldest-to-newest, at most max.
func (l *eventLog) Recent(max int) []Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.n
	if max > 0 && n > max {
		n = max
	}
	out := make([]Event, 0, n)
	for i := n - 1; i >= 0; i-- {
		idx := (l.head - 1 - i + l.cap*2) % l.cap
		out = append(out, l.ring[idx])
	}
	return out
}

func (l *eventLog) Subscribe() chan Event {
	ch := make(chan Event, 64)
	l.mu.Lock()
	l.subs[ch] = struct{}{}
	l.mu.Unlock()
	return ch
}

func (l *eventLog) Unsubscribe(ch chan Event) {
	l.mu.Lock()
	delete(l.subs, ch)
	l.mu.Unlock()
}
