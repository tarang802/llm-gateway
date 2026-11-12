package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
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
		{"huge max_context", entry("a", "openai", "1", "1", "1", "10000001"), "max_context"},
		{"huge price_in", entry("a", "openai", "1", "1000000001", "1", "100"), "price_in"},
		{"huge price_out", entry("a", "openai", "1", "1", "1000000001", "100"), "price_out"},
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
		"RETRY_RATIO", "RETRY_FLOOR", "ROUTING", "BREAKER_WINDOW", "BREAKER_MIN_REQUESTS",
		"BREAKER_FAILURE_RATIO", "BREAKER_COOLDOWN", "BREAKER_MAX_COOLDOWN", "BREAKER_PROBES"} {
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
	if s.ReservationTTL != 15*time.Minute {
		t.Fatalf("ReservationTTL default = %v, want 15m", s.ReservationTTL)
	}
	if s.Routing != "weighted" {
		t.Fatalf("Routing default = %q, want weighted", s.Routing)
	}
	if s.HoldBackN != 8 || s.RetryRatio != 0.2 || s.RetryFloor != 3 {
		t.Fatalf("unexpected defaults: %+v", s)
	}
	want := Breaker{Window: 10 * time.Second, MinRequests: 5, FailureRatio: 0.5,
		Cooldown: 10 * time.Second, MaxCooldown: 2 * time.Minute, Probes: 3}
	if s.Breaker != want {
		t.Fatalf("Breaker defaults = %+v, want %+v", s.Breaker, want)
	}
}

func TestFromEnvBreaker(t *testing.T) {
	t.Setenv("BREAKER_WINDOW", "30s")
	t.Setenv("BREAKER_MIN_REQUESTS", "20")
	t.Setenv("BREAKER_FAILURE_RATIO", "0.8")
	t.Setenv("BREAKER_COOLDOWN", "5s")
	t.Setenv("BREAKER_MAX_COOLDOWN", "1m")
	t.Setenv("BREAKER_PROBES", "1")
	s, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	want := Breaker{Window: 30 * time.Second, MinRequests: 20, FailureRatio: 0.8,
		Cooldown: 5 * time.Second, MaxCooldown: time.Minute, Probes: 1}
	if s.Breaker != want {
		t.Fatalf("Breaker = %+v, want %+v", s.Breaker, want)
	}

	for k, bad := range map[string]string{
		"BREAKER_FAILURE_RATIO": "1.5",
		"BREAKER_MIN_REQUESTS":  "0",
		"BREAKER_PROBES":        "-1",
		"BREAKER_WINDOW":        "0s",
		"BREAKER_MAX_COOLDOWN":  "1s", // below BREAKER_COOLDOWN
	} {
		t.Run(k, func(t *testing.T) {
			t.Setenv(k, bad)
			if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), k) {
				t.Fatalf("%s=%s: want %s error, got %v", k, bad, k, err)
			}
		})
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

func writeYAML(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "d.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

const keyedYAML = "deployments:\n  - name: a\n    adapter: openai\n    base_url: http://x\n    model: m\n    weight: 1\n" +
	"    price_in: 1\n    price_out: 1\n    max_context: 100\n    api_key_env: TEST_UPSTREAM_KEY\n"

func TestLoadResolvesAPIKeyEnv(t *testing.T) {
	const secret = "sk-test-0123456789abcdef"
	t.Setenv("TEST_UPSTREAM_KEY", secret)
	ds, err := Load(writeYAML(t, keyedYAML))
	if err != nil {
		t.Fatal(err)
	}
	if ds[0].APIKeyEnv != "TEST_UPSTREAM_KEY" {
		t.Fatalf("APIKeyEnv = %q", ds[0].APIKeyEnv)
	}
	if ds[0].APIKey.Reveal() != secret {
		t.Fatalf("APIKey not resolved from the environment")
	}
}

func TestLoadRejectsEmptyAPIKeyEnv(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "")
	_, err := Load(writeYAML(t, keyedYAML))
	if err == nil || !strings.Contains(err.Error(), "TEST_UPSTREAM_KEY") {
		t.Fatalf("want error naming TEST_UPSTREAM_KEY, got %v", err)
	}
}

func TestLoadWithoutAPIKeyEnv(t *testing.T) {
	ds, err := Load("../../deployments.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if ds[0].APIKey.Reveal() != "" {
		t.Fatal("APIKey set without api_key_env")
	}
}

func TestLoadIgnoresAPIKeyInYAML(t *testing.T) {
	// The key itself must never come from the file, only from the env, and
	// unknown keys (typos such as api_keyenv) are rejected.
	p := writeYAML(t, strings.Replace(keyedYAML, "    api_key_env: TEST_UPSTREAM_KEY\n", "    api_key: sk-from-file\n", 1))
	if _, err := Load(p); err == nil || !strings.Contains(err.Error(), "api_key") {
		t.Fatalf("want unknown-field error for api_key, got %v", err)
	}
}

func TestAPIKeyNeverPrinted(t *testing.T) {
	const secret = "sk-test-0123456789abcdef"
	t.Setenv("TEST_UPSTREAM_KEY", secret)
	ds, err := Load(writeYAML(t, keyedYAML))
	if err != nil {
		t.Fatal(err)
	}
	d := ds[0]
	js, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	ym, err := yaml.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	var logBuf bytes.Buffer
	slog.New(slog.NewTextHandler(&logBuf, nil)).Info("deployment", "d", d, "key", d.APIKey)
	slog.New(slog.NewJSONHandler(&logBuf, nil)).Info("deployment", "d", d, "key", d.APIKey)
	for name, s := range map[string]string{
		"%v": fmt.Sprintf("%v", d), "%+v": fmt.Sprintf("%+v", d), "%#v": fmt.Sprintf("%#v", d),
		"%s key": fmt.Sprintf("%s", d.APIKey), "json": string(js), "yaml": string(ym), "slog": logBuf.String(),
		"error": fmt.Errorf("bad deployment %v", d).Error(),
	} {
		if strings.Contains(s, secret) {
			t.Fatalf("%s leaks the API key: %s", name, s)
		}
	}
}
