package failover

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Syuam/failover-gw/internal/quality"
)

func (e *Engine) SetAudit(s *quality.Store) { e.audit = s }
func (e *Engine) AdminQuality(w http.ResponseWriter, r *http.Request) {
	if e.audit == nil {
		http.Error(w, "quality audit unavailable", 503)
		return
	}
	e.audit.ServeHTTP(w, r)
}

// The old 32-bit live event ID collides too often for a persistent history.
func eventReqID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}

type windowStat = quality.WindowStat

func (e *Engine) windowStats(tokensPerSecond, maxExtra int) map[[2]string]windowStat {
	if e.audit == nil {
		return nil
	}
	return e.audit.WindowStats(tokensPerSecond, maxExtra)
}

type auditKey struct{}
type auditChain struct {
	id, group, model string
	rows             []quality.Attempt
	timed            int
}

// timing runs once per hop. A hop may issue multiple attempts (internal
// retries) or none (local validation); never retag a previous hop's rows.
func (a *auditChain) timing(first time.Duration, inputTokens int, budget time.Duration, stream bool) {
	if a == nil {
		return
	}
	for ; a.timed < len(a.rows); a.timed++ {
		r := &a.rows[a.timed]
		r.InputTokens, r.WindowMS, r.Stream = inputTokens, budget.Milliseconds(), stream
		if (r.Reason == "ok" || r.OutputCount > 0) && first > 0 {
			// Reserve zero for unavailable measurements, including legacy rows.
			r.FirstMS = max(1, first.Milliseconds())
		}
	}
}

func supplierName(base string) string {
	u, err := url.Parse(base)
	if err != nil {
		return "未知"
	}
	host := strings.ToLower(u.Hostname())
	switch host {
	case "svip.aicmp.cc", "www.aicmp.cc":
		return "AICMP"
	case "api.tokenfree.dev":
		return "TokenFree"
	case "bearlab.space":
		return "BearLab"
	case "api.nbility.ai":
		return "Nbility"
	case "hk.ainzy.net":
		return "Ainzy"
	case "vip.topapi.io":
		return "Top-API"
	case "api.siliconflow.cn":
		return "硅基流动"
	}
	return host
}

func auditReason(result hopOutcome, status int, err error) string {
	if f, ok := err.(streamFault); ok && (result == outcomeError || result == outcomeEmpty) {
		return string(f)
	}
	switch result {
	case outcomeDelivered:
		return "ok"
	case outcomeClientGone:
		return "canceled"
	case outcomeWindow:
		return "timeout"
	case outcomeEmpty:
		return "empty"
	case outcomeInterrupted:
		return "stream"
	}
	var ne net.Error
	switch {
	case status == 429:
		return "429"
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	case errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case status == 0 || ne != nil:
		return "network"
	default:
		return "other"
	}
}

func (a *auditChain) add(start time.Time, c candidate, status int, result hopOutcome, err error) {
	a.rows = append(a.rows, quality.Attempt{Req: a.id, At: start.UnixMilli(), MS: time.Since(start).Milliseconds(), Channel: c.up.Name, Supplier: supplierName(c.up.BaseURL), Group: a.group, Model: a.model, Status: status, Reason: auditReason(result, status, err)})
}

func (a *auditChain) finish(store *quality.Store) {
	// Attribute a rescue once, not once for every failed retry in the chain.
	if n := len(a.rows); n > 1 && a.rows[n-1].Reason == "ok" {
		for i := n - 2; i >= 0; i-- {
			prev := &a.rows[i]
			if prev.Channel != a.rows[n-1].Channel && prev.Reason != "canceled" && prev.Reason != "ok" {
				prev.Rescued = true
				break
			}
		}
	}
	store.Record(a.rows)
}
