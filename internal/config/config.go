package config

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration accepts "30s" / "2m" or a bare number of seconds.
type Duration time.Duration

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err == nil {
		if v, err := time.ParseDuration(s); err == nil {
			*d = Duration(v)
			return nil
		}
		if n, err := strconv.Atoi(s); err == nil {
			*d = Duration(time.Duration(n) * time.Second)
			return nil
		}
		return fmt.Errorf("invalid duration %q: want e.g. \"30s\" or seconds", s)
	}
	var n int64
	if err := value.Decode(&n); err != nil {
		return fmt.Errorf("duration must be a string like \"30s\" or seconds: %w", err)
	}
	*d = Duration(time.Duration(n) * time.Second)
	return nil
}

func (d Duration) D() time.Duration { return time.Duration(d) }

// Upstream is one provider endpoint. BaseURL is the API root, e.g.
// https://api.example.com/v1 (no trailing slash, no /chat/completions).
type Upstream struct {
	Name    string            `yaml:"name"`
	Kind    string            `yaml:"kind"` // openai (anthropic, gemini planned)
	BaseURL string            `yaml:"base_url"`
	APIKey  string            `yaml:"api_key"`
	Headers map[string]string `yaml:"headers"`
	// Window overrides the global pre-output window for every hop to this
	// upstream. Use it for providers that are slow to first token on large
	// contexts — a hard 30s budget would false-kill them and, worse, cascade:
	// every candidate killed in turn although all were merely slow.
	Window Duration `yaml:"window"`
}

// Target binds a client model to one upstream model at a priority. Higher
// priority is tried first; weight only breaks ties between equal priorities.
type Target struct {
	Upstream string `yaml:"upstream"`
	Model    string `yaml:"model"`
	Priority int    `yaml:"priority"`
	Weight   int    `yaml:"weight"`
	// Window overrides both the global and the upstream-level pre-output
	// window for this specific model binding. Long-context models on slow
	// providers belong here.
	Window Duration `yaml:"window"`
}

type Config struct {
	Listen string `yaml:"listen"`
	// MasterKey protects the gateway itself; empty disables auth (put it
	// behind your billing gateway and firewall instead).
	MasterKey string `yaml:"master_key"`

	// Window bounds how long one hop may stay silent BEFORE the first
	// effective token. Once content reaches the client a hop is never retried.
	Window          Duration `yaml:"window"`
	NonStreamWindow Duration `yaml:"nonstream_window"`
	OrderTimeout    Duration `yaml:"order_timeout"`

	// StallTimeout watchdogs upstream inactivity AFTER content commit:
	// once the first visible byte reached the client the hop can no longer
	// be replayed, but the upstream may still die mid-stream. Without a
	// watchdog such a stream would hang forever. Any upstream byte —
	// including whitespace and ping frames — resets the watchdog.
	StallTimeout Duration `yaml:"stall_timeout"`

	CooldownBase Duration `yaml:"cooldown_base"`
	CooldownMax  Duration `yaml:"cooldown_max"`

	// RedisURL enables optional state persistence: cooldowns, sticky sessions
	// and measured evidence survive restarts. Memory stays authoritative —
	// Redis is a cold snapshot store, flushed every few seconds and hydrated
	// at startup. Empty disables persistence entirely (pure in-memory).
	RedisURL string `yaml:"redis_url"`

	// Session affinity: remember which upstream recently served a
	// conversation so follow-ups return to it. Upstream prompt caches make
	// sticky traffic dramatically cheaper, so a sticky home wins ties unless
	// it is cooling or measurably worse than the best candidate by more than
	// StickyMargin.
	StickyTTL    Duration `yaml:"sticky_ttl"`    // how long a home is remembered; 0 disables stickiness
	StickyMargin float64  `yaml:"sticky_margin"` // composite-score deficit the home may carry and still win

	// PriorityWeight converts measured reliability into ordering points:
	// effective rank = priority + PriorityWeight × success_rate. Priority is
	// therefore a weighted input — the operator's cost preference — never an
	// absolute guarantee. A cheap tier keeps its seat only while it actually
	// delivers; a success-rate gap of 1/PriorityWeight points costs exactly
	// one tier. The customer comes first: a dead-but-cheap provider loses to
	// a live-but-pricier one as soon as the math says so. 0 restores strict
	// static priority.
	PriorityWeight float64 `yaml:"priority_weight"`

	// FastRetry allows immediate same-upstream retries for failures that are
	// both cheap and plausibly transient: connection errors before response
	// headers (the classic half-open pooled connection) and fast 502/503/504
	// overload blips. A retry is only justified when the failure cost
	// milliseconds, never when it costs a window: silence, timeouts, empty
	// deliveries and deterministic 4xx never retry. FastRetryUnder bounds
	// what "fast" means — a 503 that took 30s must not be doubled.
	FastRetry      int      `yaml:"fast_retry"`
	FastRetryUnder Duration `yaml:"fast_retry_under"`

	// Dynamic window scaling: time to first token grows with input size
	// because prefill cost is linear in prompt length. The effective window
	// is base + tokens/1000 × WindowPer1K, capped at base + WindowMaxExtra.
	// Token counting is an estimate (chars/4) — it sizes a timeout, not a bill.
	WindowPer1K    Duration `yaml:"window_per_1k"`    // extra seconds per 1k input tokens
	WindowMaxExtra Duration `yaml:"window_max_extra"` // cap on the dynamic addition

	// EvidenceHalfLife controls how fast measured evidence decays toward the
	// neutral prior. Without decay a suppressed upstream could never recover:
	// the weighting starves it of traffic, and starved of traffic it can never
	// update its evidence — an explore/exploit deadlock. Decay reopens the
	// door: old failures fade, recovering upstreams win traffic back on merit.
	EvidenceHalfLife Duration `yaml:"evidence_half_life"`

	Upstreams []Upstream          `yaml:"upstreams"`
	Models    map[string][]Target `yaml:"models"`
}

const (
	DefaultListen          = ":8080"
	DefaultWindow          = 30 * time.Second
	DefaultNonStreamWindow = 180 * time.Second
	DefaultOrderTimeout    = 360 * time.Second
	DefaultStallTimeout    = 60 * time.Second
	DefaultCooldownBase    = 30 * time.Second
	DefaultCooldownMax     = 2 * time.Minute
	DefaultStickyTTL       = 30 * time.Minute
	DefaultStickyMargin    = 0.15
	DefaultPriorityWeight  = 2.0
	DefaultEvidenceHalfLife = 10 * time.Minute
	DefaultWindowPer1K      = 2 * time.Second
	DefaultWindowMaxExtra   = 120 * time.Second
	DefaultFastRetry        = 1
	DefaultFastRetryUnder   = 1500 * time.Millisecond
)

// Load reads path, expands ${ENV} references, applies defaults and validates.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg Config
	if err := yaml.Unmarshal([]byte(os.ExpandEnv(string(raw))), &cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Listen == "" {
		c.Listen = DefaultListen
	}
	if c.Window <= 0 {
		c.Window = Duration(DefaultWindow)
	}
	if c.NonStreamWindow <= 0 {
		c.NonStreamWindow = Duration(DefaultNonStreamWindow)
	}
	if c.OrderTimeout <= 0 {
		c.OrderTimeout = Duration(DefaultOrderTimeout)
	}
	if c.StallTimeout <= 0 {
		c.StallTimeout = Duration(DefaultStallTimeout)
	}
	if c.StickyTTL < 0 {
		c.StickyTTL = 0
	}
	if c.StickyMargin <= 0 {
		c.StickyMargin = DefaultStickyMargin
	}
	if c.FastRetry == 0 {
		c.FastRetry = DefaultFastRetry // unset: sane default
	} else if c.FastRetry < 0 {
		c.FastRetry = 0 // explicit negative: disable fast retries entirely
	}
	if c.FastRetryUnder <= 0 {
		c.FastRetryUnder = Duration(DefaultFastRetryUnder)
	}
	if c.WindowPer1K < 0 {
		c.WindowPer1K = 0
	}
	if c.WindowMaxExtra <= 0 {
		c.WindowMaxExtra = Duration(DefaultWindowMaxExtra)
	}
	if c.EvidenceHalfLife <= 0 {
		c.EvidenceHalfLife = Duration(DefaultEvidenceHalfLife)
	}
	if c.PriorityWeight <= 0 {
		// explicit zero means strict static priority; negative is nonsense
		if c.PriorityWeight < 0 {
			c.PriorityWeight = 0
		}
	}
	if c.CooldownBase <= 0 {
		c.CooldownBase = Duration(DefaultCooldownBase)
	}
	if c.CooldownMax <= 0 || c.CooldownMax < c.CooldownBase {
		c.CooldownMax = Duration(DefaultCooldownMax)
	}
}

func (c *Config) validate() error {
	if len(c.Upstreams) == 0 {
		return fmt.Errorf("no upstreams configured")
	}
	seen := map[string]bool{}
	for i := range c.Upstreams {
		u := &c.Upstreams[i]
		if u.Name == "" {
			return fmt.Errorf("upstream #%d has no name", i+1)
		}
		if seen[u.Name] {
			return fmt.Errorf("duplicate upstream %q", u.Name)
		}
		seen[u.Name] = true
		if u.Kind == "" {
			u.Kind = "openai"
		}
		switch u.Kind {
		case "openai", "anthropic":
		default:
			return fmt.Errorf("upstream %q: unsupported kind %q (openai or anthropic)", u.Name, u.Kind)
		}
		if strings.TrimSpace(u.BaseURL) == "" {
			return fmt.Errorf("upstream %q has no base_url", u.Name)
		}
		u.BaseURL = strings.TrimRight(u.BaseURL, "/")
		if u.Window < 0 {
			return fmt.Errorf("upstream %q: negative window", u.Name)
		}
	}
	if len(c.Models) == 0 {
		return fmt.Errorf("no models configured")
	}
	for model, targets := range c.Models {
		if len(targets) == 0 {
			return fmt.Errorf("model %q has no targets", model)
		}
		for _, t := range targets {
			if t.Window < 0 {
				return fmt.Errorf("model %q target %q: negative window", model, t.Upstream)
			}
			if !seen[t.Upstream] {
				return fmt.Errorf("model %q references unknown upstream %q", model, t.Upstream)
			}
			if t.Model == "" {
				return fmt.Errorf("model %q: target %q has no upstream model", model, t.Upstream)
			}
		}
	}
	return nil
}

func (c *Config) UpstreamByName(name string) (Upstream, bool) {
	for _, u := range c.Upstreams {
		if u.Name == name {
			return u, true
		}
	}
	return Upstream{}, false
}

// Targets returns the model's targets ordered by priority desc then weight
// desc, so the caller can walk them top to bottom.
func (c *Config) Targets(model string) []Target {
	targets := append([]Target(nil), c.Models[model]...)
	sort.SliceStable(targets, func(i, j int) bool {
		if targets[i].Priority != targets[j].Priority {
			return targets[i].Priority > targets[j].Priority
		}
		return targets[i].Weight > targets[j].Weight
	})
	return targets
}

// Models returns configured model names, sorted.
func (c *Config) ModelNames() []string {
	names := make([]string, 0, len(c.Models))
	for name := range c.Models {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
