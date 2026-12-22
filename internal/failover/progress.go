package failover

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/Syuam/failover-gw/internal/quality"
)

// Only the streaming reader mutates this state. No frames or user data survive.
type outputProgress struct {
	diag                       streamDiagnostic
	last                       time.Time
	count                      int
	second, longest, heartbeat time.Duration
}

func (p *outputProgress) advance(now time.Time) {
	if p.count > 0 {
		gap := now.Sub(p.last)
		if p.count == 1 {
			p.second = gap
		}
		p.longest = max(p.longest, gap)
	}
	p.last = now
	p.count++
}

func (p *outputProgress) record(a *quality.Attempt, result hopOutcome, limit time.Duration) {
	if p.count == 0 {
		return
	}
	a.Interrupted = result == outcomeInterrupted
	if a.Interrupted {
		p.longest = max(p.longest, time.Since(p.last))
	}
	a.OutputCount = p.count
	a.SecondMS = p.second.Milliseconds()
	a.MaxGapMS = p.longest.Milliseconds()
	a.HeartbeatMS = p.heartbeat.Milliseconds()
	a.SecondLimitSec = int(limit / time.Second)
}

func isHeartbeat(line []byte) bool {
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		return false
	}
	if line[0] == ':' {
		return true
	}
	data, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		return false
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("ping")) {
		return true
	}
	var ev struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(data, &ev) != nil {
		return false
	}
	switch ev.Type {
	case "ping", "heartbeat", "keepalive", "response.in_progress":
		return true
	}
	return false
}

// Stop before Reset: an AfterFunc already dispatched must never cancel a
// newly accepted frame. One timer enforces the earlier of two deadlines.
func (p *outputProgress) rearm(timer *time.Timer, c candidate, now time.Time, effective bool) bool {
	if !p.last.IsZero() && now.Sub(p.last) >= c.outputStall {
		return false
	}
	if !timer.Stop() {
		return false
	}
	if effective {
		p.advance(now)
	}
	timer.Reset(min(c.stall, c.outputStall-now.Sub(p.last)))
	return true
}
