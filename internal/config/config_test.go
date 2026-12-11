package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadDefaultsAndEnvExpansion(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "sk-test")
	path := writeConfig(t, `
upstreams:
  - name: a
    base_url: https://a.example.com/v1/
    api_key: ${TEST_UPSTREAM_KEY}
models:
  m:
    - {upstream: a, model: m-up, priority: 3}
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != DefaultListen {
		t.Fatalf("listen = %q, want %q", cfg.Listen, DefaultListen)
	}
	if cfg.Window.D() != DefaultWindow || cfg.NonStreamWindow.D() != DefaultNonStreamWindow {
		t.Fatalf("windows = %v/%v", cfg.Window.D(), cfg.NonStreamWindow.D())
	}
	if cfg.CooldownBase.D() != DefaultCooldownBase || cfg.CooldownMax.D() != DefaultCooldownMax {
		t.Fatalf("cooldowns = %v/%v", cfg.CooldownBase.D(), cfg.CooldownMax.D())
	}
	if got := cfg.Upstreams[0].APIKey; got != "sk-test" {
		t.Fatalf("api_key = %q, want env expansion", got)
	}
	if got := cfg.Upstreams[0].BaseURL; got != "https://a.example.com/v1" {
		t.Fatalf("base_url = %q, want trailing slash trimmed", got)
	}
	if cfg.Upstreams[0].Kind != "openai" {
		t.Fatalf("kind = %q, want default openai", cfg.Upstreams[0].Kind)
	}
}

func TestLoadValidation(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{"no upstreams", "models:\n  m:\n    - {upstream: a, model: m}\n"},
		{"duplicate upstream", "upstreams:\n  - {name: a, base_url: https://a}\n  - {name: a, base_url: https://b}\nmodels:\n  m:\n    - {upstream: a, model: m}\n"},
		{"unknown target", "upstreams:\n  - {name: a, base_url: https://a}\nmodels:\n  m:\n    - {upstream: b, model: m}\n"},
		{"unsupported kind", "upstreams:\n  - {name: a, kind: anthropic, base_url: https://a}\nmodels:\n  m:\n    - {upstream: a, model: m}\n"},
		{"missing model on target", "upstreams:\n  - {name: a, base_url: https://a}\nmodels:\n  m:\n    - {upstream: a}\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Load(writeConfig(t, tc.body)); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestTargetsOrdering(t *testing.T) {
	cfg := &Config{Models: map[string][]Target{
		"m": {
			{Upstream: "c", Model: "m", Priority: 1, Weight: 9},
			{Upstream: "a", Model: "m", Priority: 9},
			{Upstream: "b", Model: "m", Priority: 5, Weight: 2},
			{Upstream: "d", Model: "m", Priority: 5, Weight: 7},
		},
	}}
	got := cfg.Targets("m")
	want := []string{"a", "d", "b", "c"}
	for i, name := range want {
		if got[i].Upstream != name {
			t.Fatalf("order[%d] = %q, want %q (full: %+v)", i, got[i].Upstream, name, got)
		}
	}
	if len(cfg.Targets("missing")) != 0 {
		t.Fatal("unknown model must have no targets")
	}
}

func TestDurationParsing(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
window: 1500ms
order_timeout: 90
upstreams:
  - {name: a, base_url: https://a}
models:
  m:
    - {upstream: a, model: m}
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Window.D() != 1500*time.Millisecond {
		t.Fatalf("window = %v", cfg.Window.D())
	}
	if cfg.OrderTimeout.D() != 90*time.Second {
		t.Fatalf("order_timeout = %v", cfg.OrderTimeout.D())
	}
}
