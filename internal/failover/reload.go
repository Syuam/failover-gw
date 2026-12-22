package failover

import (
	"errors"
	"github.com/Syuam/failover-gw/internal/config"
	"slices"
)

func (e *Engine) gateState() *admissionGate {
	if e.sharedGate != nil {
		return e.sharedGate
	}
	return &e.gate
}
func (e *Engine) spoolState() *replayStore {
	if e.sharedSpool != nil {
		return e.sharedSpool
	}
	return &e.spool
}

// Reconfigure builds an independent generation. Callers serialize admin writes
// with publication. Do not copy mutexes, replace SQLite stores or reload stale
// policy files while requests from the previous generation are draining.
func (e *Engine) Reconfigure(c *config.Config) (*Engine, error) {
	old := e.cfg
	if c.Listen != old.Listen || c.RedisURL != old.RedisURL {
		return nil, errors.New("listen and redis_url require a restart")
	}
	if c.MasterKey == "" && (old.MasterKey != "" || len(e.keys.List()) > 0) {
		return nil, errors.New("cannot disable authentication")
	}
	health := e.health
	if c.CooldownBase != old.CooldownBase || c.CooldownMax != old.CooldownMax || c.OrderTimeout != old.OrderTimeout {
		health = NewHealth(c.CooldownBase.D(), c.CooldownMax.D(), c.OrderTimeout.D())
	}
	client := e.client
	if c.LargeConcurrency != old.LargeConcurrency {
		client = nil
	}
	n := NewEngine(c, client, health, e.metrics, e.log)
	n.homes = e.homes
	n.errorDB = e.errorDB
	n.keys, n.audit, n.events, n.ts, n.store = e.keys, e.audit, e.events, e.ts, e.store
	if c.EvidenceHalfLife == old.EvidenceHalfLife {
		n.stats, n.keyStats, n.routeKeys = e.stats, e.keyStats, e.routeKeys
	}
	if c.StickyTTL == old.StickyTTL {
		n.sticky = e.sticky
	}
	n.sharedGate, n.sharedSpool = e.gateState(), e.spoolState()
	if c.SpoolWorkers == old.SpoolWorkers {
		n.spool.workers = e.spool.workers
	}
	for _, k := range e.keys.List() {
		if k.Disabled {
			continue
		}
		for m, s := range k.Models {
			if e.hasRoute(k, m, s) && !n.hasRoute(k, m, s) {
				return nil, errors.New("remove active key/model scope before deleting its last route")
			}
		}
	}
	w := &e.windows
	w.mu.Lock()
	defer w.mu.Unlock()
	v := w.current.Load()
	if v != nil {
		if v.Revision == 0 {
			v = n.staticWindows()
		}
		nw := &n.windows
		nw.path, nw.source, nw.warning, nw.previous = w.path, w.source, w.warning, w.previous
		nw.primaryOK, nw.backupOK, nw.previousOK = w.primaryOK, w.backupOK, w.previousOK
		nw.current.Store(v)
	}
	if n.sticky != e.sticky {
		n.loadAffinity()
	}
	return n, nil
}
func (e *Engine) hasRoute(k APIKey, m string, s KeyModelScope) bool {
	if len(e.cfg.Models[m]) == 0 {
		return false
	}
	for _, t := range e.withAttached(m, e.cfg.Targets(m), s) {
		if _, ok := e.cfg.UpstreamByName(t.Upstream); ok && k.allows(t.Upstream) && (len(s.Upstreams) == 0 || slices.Contains(s.Upstreams, t.Upstream)) {
			return true
		}
	}
	return false
}

// Releases by old requests must observe new capacity, even after a decrease.
func (e *Engine) ActivateLimits() {
	g := e.gateState()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.limits = e.cfg
	e.wakeLocked(g)
}
