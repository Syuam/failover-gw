package failover

import "strings"

// Only a complete trailing segment is significant. Pool names, speed and billing
// variants (e.g. -max-pool, -highspeed and -percall) remain independent models.
func splitEffort(model string) (base, effort string) {
	i := strings.LastIndexByte(model, '-')
	if i > 0 {
		if suffix := knownEffort(model[i+1:]); suffix != "" {
			return model[:i], suffix
		}
	}
	return model, ""
}

func knownEffort(level string) string {
	switch normalized := strings.ToLower(level); normalized {
	case "none", "minimal", "low", "medium", "high", "xhigh", "max":
		return normalized
	}
	return ""
}

// Resolve both client syntaxes before checking the key. Never fall back from a
// configured variant to the base route on permission failures or outages.
func (e *Engine) effortRoute(model, field string) (string, bool) {
	base, suffix := splitEffort(model)
	if suffix != "" && field != "" && !strings.EqualFold(suffix, field) {
		return "", false
	}
	if suffix != "" {
		// Never let m-high-low select m-high's ACL while requesting low.
		if _, nested := splitEffort(base); nested != "" {
			return "", false
		}
		if len(e.cfg.Models[model]) != 0 {
			return model, true
		}
	} else {
		suffix = knownEffort(field)
	}
	if suffix != "" {
		if variant := base + "-" + suffix; len(e.cfg.Models[variant]) != 0 {
			return variant, true
		}
	}
	return base, true
}

// A target suffix is a per-hop default, never carried over to the next
// supplier. A client-selected level takes precedence over this default.
func targetEffort(target, client, field string) (string, string) {
	base, level := splitEffort(target)
	if _, requested := splitEffort(client); requested != "" {
		return base, requested
	}
	if field != "" {
		return base, strings.ToLower(field)
	}
	return base, level
}
