package failover

import (
	"errors"
	"github.com/Syuam/failover-gw/internal/config"
	"math"
	"slices"
)

var ErrUnavailable = errors.New("candidate no longer available")

func wireMapping(model, mapped string) (string, string) {
	_, level := splitEffort(model)
	wire, def := splitEffort(mapped)
	if level == "" {
		level = def
	}
	return wire, level
}

// Derive support from known routes only, never from a provider's name or URL.
// A shared physical model can appear under multiple customer-facing aliases.
func (e *Engine) candidates(model string) []TargetView {
	base, level := splitEffort(model)
	seen := map[string]bool{}
	physical := map[string]bool{}
	for _, t := range e.cfg.Models[model] {
		seen[t.Upstream] = true
		wire, _ := splitEffort(t.Model)
		physical[wire] = true
	}
	var out []TargetView
	add := func(t config.Target, source string, inactive bool) {
		if seen[t.Upstream] {
			return
		}
		seen[t.Upstream] = true
		wire, effort := wireMapping(model, t.Model)
		out = append(out, TargetView{Upstream: t.Upstream, Model: t.Model, Source: source, Inactive: inactive, WireModel: wire, Effort: effort})
	}
	for _, t := range e.cfg.Inactive[model] {
		add(t, model, true)
	}
	// Prefer the exact base route over a commercial alias.
	names := e.cfg.ModelNames()
	for _, source := range append([]string{base}, names...) {
		if source == model {
			continue
		}
		_, suffix := splitEffort(source)
		if suffix != "" && suffix != level {
			continue
		}
		for _, t := range e.cfg.Models[source] {
			wire, def := splitEffort(t.Model)
			if def != "" && def != level {
				continue
			}
			if source == base || physical[wire] {
				add(t, source, false)
			}
		}
	}
	return out
}

func (e *Engine) withAttached(model string, targets []config.Target, scope KeyModelScope) []config.Target {
	if len(scope.Attached) == 0 || len(scope.Upstreams) == 0 {
		return targets
	}
	for _, c := range e.candidates(model) {
		if !c.Inactive && scope.Attached[c.Upstream] == c.Model && slices.Contains(scope.Upstreams, c.Upstream) {
			targets = append(targets, config.Target{Upstream: c.Upstream, Model: c.Model, Priority: c.Priority, Weight: 1})
		}
	}
	return targets
}

// Attach serializes the read/modify/write with other key edits. Never add a
// global route, and never expand another model when widening the pool.
func (e *Engine) Attach(id, model, upstream, mapped string) error {
	s := e.keys
	s.write.Lock()
	defer s.write.Unlock()
	k, ok := s.Get(adminID(id))
	if !ok {
		return ErrKeyNotFound
	}
	if k.Disabled || !k.allowsModel(model) || len(e.cfg.Models[model]) == 0 {
		return ErrUnavailable
	}
	scope := k.Models[model]
	valid, extra := false, false
	for _, t := range e.cfg.Models[model] {
		if t.Upstream == upstream && t.Model == mapped {
			valid = true
		}
	}
	if !valid {
		for _, c := range e.candidates(model) {
			if !c.Inactive && c.Upstream == upstream && c.Model == mapped {
				valid = true
				extra = true
				break
			}
		}
	}
	if !valid {
		return ErrUnavailable
	}
	priority := 0
	found := false
	for _, t := range e.withAttached(model, e.cfg.Targets(model), scope) {
		if !k.allows(t.Upstream) || (len(scope.Upstreams) > 0 && !slices.Contains(scope.Upstreams, t.Upstream)) {
			continue
		}
		if t.Upstream == upstream {
			return nil
		}
		p := t.Priority
		if n, ok := scope.PriorityOverride[t.Upstream]; ok {
			p = n
		}
		if !found || p < priority {
			priority = p
			found = true
		}
	}
	if found && priority > math.MinInt {
		priority--
	}
	next := k.clone()
	if len(next.Models) == 0 {
		next.Models = map[string]KeyModelScope{}
		for m := range e.cfg.Models {
			next.Models[m] = KeyModelScope{}
		}
	}
	if !k.allows(upstream) {
		for m, sc := range next.Models {
			if m == model {
				continue
			}
			if len(sc.Upstreams) == 0 {
				sc.Upstreams = slices.Clone(k.Bindings)
			} else {
				sc.Upstreams = slices.DeleteFunc(sc.Upstreams, func(u string) bool { return u == upstream })
				if len(sc.Upstreams) == 0 {
					return ErrUnavailable
				} // empty list would mean wildcard
			}
			next.Models[m] = sc
		}
		next.Bindings = append(next.Bindings, upstream)
	}
	sc := next.Models[model]
	if len(sc.Upstreams) == 0 {
		for _, t := range e.cfg.Models[model] {
			if k.allows(t.Upstream) {
				sc.Upstreams = append(sc.Upstreams, t.Upstream)
			}
		}
	}
	if !slices.Contains(sc.Upstreams, upstream) {
		sc.Upstreams = append(sc.Upstreams, upstream)
	}
	if extra {
		if sc.Attached == nil {
			sc.Attached = map[string]string{}
		}
		sc.Attached[upstream] = mapped
	}
	if sc.PriorityOverride == nil {
		sc.PriorityOverride = map[string]int{}
	}
	sc.PriorityOverride[upstream] = priority
	next.Models[model] = sc
	return s.publish(next)
}
