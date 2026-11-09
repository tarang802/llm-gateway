package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadValid(t *testing.T) {
	ds, err := Load("../../deployments.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(ds) != 2 {
		t.Fatalf("want 2 deployments, got %d", len(ds))
	}
	if ds[0].PriceIn != 150 {
		t.Fatalf("PriceIn = %d, want 150", ds[0].PriceIn)
	}
	if ds[1].UpstreamModel != ds[1].Model {
		t.Fatalf("UpstreamModel should default to Model, got %q", ds[1].UpstreamModel)
	}
}

func TestLoadRejects(t *testing.T) {
	entry := func(name, adapter, weight, pin, pout, mc string) string {
		return "deployments:\n  - name: " + name + "\n    adapter: " + adapter +
			"\n    base_url: http://x\n    model: m\n    weight: " + weight +
			"\n    price_in: " + pin + "\n    price_out: " + pout +
			"\n    max_context: " + mc + "\n"
	}
	good := entry("a", "openai", "1", "1", "1", "100")
	dup := good + "  - name: a\n    adapter: openai\n    base_url: http://x\n    model: m\n    weight: 1\n    price_in: 1\n    price_out: 1\n    max_context: 100\n"
	cases := []struct {
		name, yaml, field string
	}{
		{"zero weight", entry("a", "openai", "0", "1", "1", "100"), "weight"},
		{"negative weight", entry("a", "openai", "-1", "1", "1", "100"), "weight"},
		{"negative price_in", entry("a", "openai", "1", "-1", "1", "100"), "price_in"},
		{"negative price_out", entry("a", "openai", "1", "1", "-1", "100"), "price_out"},
		{"empty name", entry(`""`, "openai", "1", "1", "1", "100"), "name"},
		{"duplicate name", dup, "name"},
		{"zero max_context", entry("a", "openai", "1", "1", "1", "0"), "max_context"},
		{"unknown adapter", entry("a", "anthropic", "1", "1", "1", "100"), "adapter"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "d.yaml")
			if err := os.WriteFile(p, []byte(c.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := Load(p)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), c.field) {
				t.Fatalf("error %q does not name field %q", err, c.field)
			}
		})
	}
}

func TestFromEnvDefaults(t *testing.T) {
	for _, k := range []string{"GATEWAY_LISTEN", "REDIS_URL", "DATABASE_URL", "ADMIN_TOKEN", "DEPLOYMENTS",
		"FAILOVER_STRATEGY", "HOLD_BACK_N", "STREAM_CHAN_SIZE", "GATEWAY_INSTANCES", "WRITE_TIMEOUT",
		"FIRST_BYTE_TIMEOUT", "IDLE_TIMEOUT", "RESERVATION_TTL", "LIMITER_MODE", "BUDGET_RESERVATION",
		"RETRY_RATIO", "RETRY_FLOOR", "ROUTING"} {
		t.Setenv(k, "")
		os.Unsetenv(k)
	}
	s, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if s.ChanSize != 64 || s.WriteTimeout != 10*time.Second || s.Strategy != "A" || !s.Reservation {
		t.Fatalf("unexpected defaults: %+v", s)
	}
	if s.DatabaseURL != "" {
		t.Fatalf("DatabaseURL default = %q, want empty (required at startup)", s.DatabaseURL)
	}
	if s.Routing != "weighted" {
		t.Fatalf("Routing default = %q, want weighted", s.Routing)
	}
	if s.HoldBackN != 8 || s.RetryRatio != 0.2 || s.RetryFloor != 3 {
		t.Fatalf("unexpected defaults: %+v", s)
	}
}

func TestFromEnvOverridesAndErrors(t *testing.T) {
	t.Setenv("STREAM_CHAN_SIZE", "16")
	t.Setenv("WRITE_TIMEOUT", "2s")
	t.Setenv("BUDGET_RESERVATION", "false")
	s, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if s.ChanSize != 16 || s.WriteTimeout != 2*time.Second || s.Reservation {
		t.Fatalf("overrides not applied: %+v", s)
	}
	t.Setenv("FAILOVER_STRATEGY", "Z")
	if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), "FAILOVER_STRATEGY") {
		t.Fatalf("want FAILOVER_STRATEGY error, got %v", err)
	}
}

func TestFromEnvRouting(t *testing.T) {
	t.Setenv("ROUTING", "ewma")
	s, err := FromEnv()
	if err != nil || s.Routing != "ewma" {
		t.Fatalf("Routing = %q, err %v", s.Routing, err)
	}
	t.Setenv("ROUTING", "random")
	if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), "ROUTING") {
		t.Fatalf("want ROUTING error, got %v", err)
	}
}

func TestFromEnvFailoverOverrides(t *testing.T) {
	t.Setenv("FAILOVER_OVERRIDES", "gpt-small=C, gpt-big=D")
	s, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if len(s.FailoverOverrides) != 2 || s.FailoverOverrides["gpt-small"] != "C" || s.FailoverOverrides["gpt-big"] != "D" {
		t.Fatalf("overrides = %v", s.FailoverOverrides)
	}
	for _, bad := range []string{"gpt-small=Z", "gpt-small", "=C", "gpt-small=C,gpt-small=D"} {
		t.Setenv("FAILOVER_OVERRIDES", bad)
		if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), "FAILOVER_OVERRIDES") {
			t.Fatalf("%q: want FAILOVER_OVERRIDES error, got %v", bad, err)
		}
	}
	t.Setenv("FAILOVER_OVERRIDES", "")
	s, err = FromEnv()
	if err != nil || len(s.FailoverOverrides) != 0 {
		t.Fatalf("empty: %v %v", s.FailoverOverrides, err)
	}
}
