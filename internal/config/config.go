package config

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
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
	// Optional exact catalog of native Messages models. nil retains legacy autodetection.
	MessageModels []string `yaml:"message_models"`
	// Override provider defaults for /responses: native, messages, disabled.
	ResponsesMode string            `yaml:"responses_mode"`
	Name          string            `yaml:"name"`
	Kind          string            `yaml:"kind"` // openai (anthropic, gemini planned)
	BaseURL       string            `yaml:"base_url"`
	APIKey        string            `yaml:"api_key"`
	Headers       map[string]string `yaml:"headers"`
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
	// Only change upstream on HTTP 4xx/5xx or a refused connection.
	StatusOrRefusedOnly bool `yaml:"status_or_refused_only"`
	// Deprecated: parsed for compatibility, never split a deadline across candidates.
	StreamBudget     Duration `yaml:"stream_budget"`
	SingleAttempt    bool     `yaml:"single_attempt"`
	AdmissionUnits   int64    `yaml:"admission_units"`
	UploadTimeout    Duration `yaml:"upload_timeout"`
	MaxInflight      int      `yaml:"max_inflight"`
	SpoolDir         string   `yaml:"spool_dir"`
	SpoolMaxMiB      int64    `yaml:"spool_max_mib"`
	SpoolWorkers     int      `yaml:"spool_workers"`
	LargeConcurrency int      `yaml:"large_concurrency"` // zero preserves the single-slot default
	AdmissionQueue   int      `yaml:"admission_queue"`
	AdmissionWait    Duration `yaml:"admission_wait"`
	Listen           string   `yaml:"listen"`
	// MasterKey protects the gateway itself; empty disables auth (put it
	// behind your billing gateway and firewall instead).
	MasterKey string `yaml:"master_key"`

	// Window bounds how long one hop may stay silent BEFORE the first
	// effective token. Once content reaches the client a hop is never retried.
	Window          Duration `yaml:"window"`
	NonStreamWindow Duration `yaml:"nonstream_window"`
	// Optional longer budget when no alternative exists. Still bounded by OrderTimeout.
	SingleNonStreamWindow Duration `yaml:"single_nonstream_window"`
	// Debug only. Never disclose provider names by default.
	ExposeUpstream bool     `yaml:"expose_upstream"`
	OrderTimeout   Duration `yaml:"order_timeout"`

	// StallTimeout watchdogs upstream inactivity AFTER content commit:
	// once the first visible byte reached the client the hop can no longer
	// be replayed, but the upstream may still die mid-stream. Without a
	// watchdog such a stream would hang forever. Any upstream byte —
	// including whitespace and ping frames — resets the watchdog.
	StallTimeout       Duration `yaml:"stall_timeout"`
	OutputStallSeconds int      `yaml:"output_stall_seconds"`
	SecondGapSeconds   int      `yaml:"second_gap_seconds"`

	CooldownBase Duration `yaml:"cooldown_base"`
	CooldownMax  Duration `yaml:"cooldown_max"`

	// RedisURL enables optional state persistence: cooldowns, sticky sessions
	// and measured evidence survive restarts. Memory stays authoritative —
	// Redis is hydrated at startup. Key configuration always uses SQLite.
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
	// Inactive capabilities are display-only; never eligible for routing.
	Inactive map[string][]Target `yaml:"inactive"`
}

const (
	DefaultListen           = ":8080"
	DefaultWindow           = 30 * time.Second
	DefaultNonStreamWindow  = 180 * time.Second
	DefaultOrderTimeout     = 1800 * time.Second
	DefaultStallTimeout     = 60 * time.Second
	DefaultCooldownBase     = 10 * time.Second
	DefaultCooldownMax      = time.Minute
	DefaultStickyTTL        = 30 * time.Minute
	DefaultStickyMargin     = 0.15
	DefaultPriorityWeight   = 2.0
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
	return Parse(raw)
}
func Parse(raw []byte) (*Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(strings.NewReader(os.ExpandEnv(string(raw))))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("invalid config syntax or unknown field")
	}
	if dec.Decode(new(any)) != io.EOF {
		return nil, fmt.Errorf("expected one config document")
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
	if c.OutputStallSeconds == 0 {
		c.OutputStallSeconds = 60
	}
	if c.SecondGapSeconds == 0 {
		c.SecondGapSeconds = 10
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
	if c.OutputStallSeconds < 0 || c.OutputStallSeconds > 600 || c.SecondGapSeconds < 0 || c.SecondGapSeconds > 600 {
		return fmt.Errorf("invalid output_stall_seconds or second_gap_seconds")
	}
	if c.UploadTimeout < 0 {
		return fmt.Errorf("invalid upload_timeout")
	}
	if c.SpoolDir != "" {
		if c.UploadTimeout == 0 {
			c.UploadTimeout = Duration(120 * time.Second)
		}
		if !filepath.IsAbs(c.SpoolDir) || c.SpoolWorkers < 1 || c.SpoolWorkers > 256 || c.SpoolMaxMiB < 64 || c.SpoolMaxMiB > 1<<30 || c.AdmissionUnits < 24 {
			return fmt.Errorf("require absolute spool_dir, spool_workers 1..256, spool_max_mib 64..1073741824 and admission_units >=24")
		}
		info, err := os.Stat(c.SpoolDir)
		if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
			return fmt.Errorf("spool_dir must be an existing private directory (0700)")
		}
	} else if c.SpoolMaxMiB != 0 || c.SpoolWorkers != 0 || c.LargeConcurrency > 64 {
		return fmt.Errorf("large_concurrency above 64 or spool settings require spool_dir")
	}
	if c.MaxInflight < 0 || c.MaxInflight > 1000000 {
		return fmt.Errorf("invalid max_inflight")
	}
	if c.LargeConcurrency < 0 || c.LargeConcurrency > 65536 || c.AdmissionQueue < 0 || c.AdmissionQueue > 256 || c.AdmissionWait < 0 || c.AdmissionWait.D() > 10*time.Second || (c.AdmissionQueue == 0) != (c.AdmissionWait == 0) {
		return fmt.Errorf("invalid large_concurrency (0..65536) or admission_queue/admission_wait (enable together, max 256/10s)")
	}
	if c.StreamBudget < 0 || c.StreamBudget > c.OrderTimeout || c.AdmissionUnits < 0 || c.AdmissionUnits > 0 && c.AdmissionUnits < 24 {
		return fmt.Errorf("invalid stream_budget or admission_units")
	}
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
		switch u.ResponsesMode {
		case "", "messages", "disabled", "native":
		default:
			return fmt.Errorf("upstream %q: invalid responses_mode", u.Name)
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
