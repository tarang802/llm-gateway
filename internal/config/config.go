// Package config loads the deployment list and process settings.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Deployment is one upstream model deployment the gateway can route to.
type Deployment struct {
	Name          string `yaml:"name"`
	Adapter       string `yaml:"adapter"`
	BaseURL       string `yaml:"base_url"`
	Model         string `yaml:"model"`
	UpstreamModel string `yaml:"upstream_model"`
	Weight        int    `yaml:"weight"`
	PriceIn       int64  `yaml:"price_in"`  // micro-USD per 1,000 input tokens
	PriceOut      int64  `yaml:"price_out"` // micro-USD per 1,000 output tokens
	MaxContext    int    `yaml:"max_context"`
	// APIKeyEnv names the environment variable holding the upstream API key.
	// The key itself never appears in the YAML file.
	APIKeyEnv string `yaml:"api_key_env"`
	// APIKey is resolved from APIKeyEnv by Load and sent as a bearer token.
	APIKey Secret `yaml:"-" json:"-"`
}

// Secret holds a credential. Every way of printing or serializing it (fmt,
// slog, JSON, YAML) yields a redaction marker; Reveal returns the value.
type Secret string

const redacted = "[REDACTED]"

// Reveal returns the secret value. Use it only where the value is sent.
func (s Secret) Reveal() string { return string(s) }

func (s Secret) mask() string {
	if s == "" {
		return ""
	}
	return redacted
}

// String implements fmt.Stringer.
func (s Secret) String() string { return s.mask() }

// GoString implements fmt.GoStringer.
func (s Secret) GoString() string { return `"` + s.mask() + `"` }

// LogValue implements slog.LogValuer.
func (s Secret) LogValue() slog.Value { return slog.StringValue(s.mask()) }

// MarshalJSON implements json.Marshaler.
func (s Secret) MarshalJSON() ([]byte, error) { return json.Marshal(s.mask()) }

// MarshalText implements encoding.TextMarshaler.
func (s Secret) MarshalText() ([]byte, error) { return []byte(s.mask()), nil }

// MarshalYAML implements yaml.Marshaler.
func (s Secret) MarshalYAML() (any, error) { return s.mask(), nil }

// Bounds on deployment numbers. With both at their maximum, one request costs
// at most 2 × 10^7 × 10^9 / 1000 = 2 × 10^13 micro-USD, far below int64's
// limit, so no cost computation can overflow.
const (
	MaxPrice        int64 = 1_000_000_000 // micro-USD per 1,000 tokens ($1,000)
	MaxContextLimit       = 10_000_000    // tokens
)

type file struct {
	Deployments []Deployment `yaml:"deployments"`
}

// Load reads and validates a deployments YAML file.
func Load(path string) ([]Deployment, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read deployments: %w", err)
	}
	var f file
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true) // catch typos such as api_keyenv
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse deployments %s: %w", path, err)
	}
	seen := map[string]bool{}
	for i := range f.Deployments {
		d := &f.Deployments[i]
		if d.Name == "" {
			return nil, fmt.Errorf("deployment %d: name must not be empty", i)
		}
		if seen[d.Name] {
			return nil, fmt.Errorf("deployment %q: duplicate name", d.Name)
		}
		seen[d.Name] = true
		if d.Adapter != "openai" {
			return nil, fmt.Errorf("deployment %q: adapter %q is not supported (only \"openai\")", d.Name, d.Adapter)
		}
		if d.Weight <= 0 {
			return nil, fmt.Errorf("deployment %q: weight must be > 0", d.Name)
		}
		if d.PriceIn < 0 || d.PriceIn > MaxPrice {
			return nil, fmt.Errorf("deployment %q: price_in must be between 0 and %d", d.Name, MaxPrice)
		}
		if d.PriceOut < 0 || d.PriceOut > MaxPrice {
			return nil, fmt.Errorf("deployment %q: price_out must be between 0 and %d", d.Name, MaxPrice)
		}
		if d.MaxContext <= 0 || d.MaxContext > MaxContextLimit {
			return nil, fmt.Errorf("deployment %q: max_context must be between 1 and %d", d.Name, MaxContextLimit)
		}
		if d.UpstreamModel == "" {
			d.UpstreamModel = d.Model
		}
		if d.APIKeyEnv != "" {
			key := os.Getenv(d.APIKeyEnv)
			if key == "" {
				return nil, fmt.Errorf("deployment %q: api_key_env names %s, which is empty or unset", d.Name, d.APIKeyEnv)
			}
			d.APIKey = Secret(key)
		}
	}
	return f.Deployments, nil
}

// Settings holds process-level configuration read from the environment.
type Settings struct {
	ListenAddr, RedisURL, DatabaseURL, AdminToken, DeploymentsPath string
	Strategy                                                       string            // "A" | "B" | "C" | "D"
	FailoverOverrides                                              map[string]string // model -> strategy, from FAILOVER_OVERRIDES
	HoldBackN, ChanSize, Instances                                 int
	WriteTimeout, FirstByteTimeout, IdleTimeout, ReservationTTL    time.Duration
	LimiterMode                                                    string // "fail_open" | "fail_closed" | "local_fraction"
	Reservation                                                    bool
	RetryRatio                                                     float64
	RetryFloor                                                     int
	Routing                                                        string // "weighted" | "ewma"
	Breaker                                                        Breaker
}

// Breaker tunes the per-deployment circuit breakers (BREAKER_* variables).
type Breaker struct {
	Window       time.Duration // rolling failure window
	MinRequests  int           // requests in the window before the ratio applies
	FailureRatio float64       // failures / requests that opens the breaker, in (0, 1]
	Cooldown     time.Duration // first open period; doubles on each failed recovery
	MaxCooldown  time.Duration // cap on the open period
	Probes       int           // half-open probes; all must succeed to close
}

// FromEnv builds Settings from environment variables, applying defaults.
func FromEnv() (Settings, error) {
	var err error
	str := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		return def
	}
	fail := func(k string, e error) {
		if err == nil {
			err = fmt.Errorf("%s: %w", k, e)
		}
	}
	num := func(k string, def int) int {
		v := os.Getenv(k)
		if v == "" {
			return def
		}
		n, e := strconv.Atoi(v)
		if e != nil {
			fail(k, e)
			return def
		}
		return n
	}
	dur := func(k string, def time.Duration) time.Duration {
		v := os.Getenv(k)
		if v == "" {
			return def
		}
		d, e := time.ParseDuration(v)
		if e != nil {
			fail(k, e)
			return def
		}
		return d
	}
	flt := func(k string, def float64) float64 {
		v := os.Getenv(k)
		if v == "" {
			return def
		}
		f, e := strconv.ParseFloat(v, 64)
		if e != nil {
			fail(k, e)
			return def
		}
		return f
	}
	boolean := func(k string, def bool) bool {
		v := os.Getenv(k)
		if v == "" {
			return def
		}
		b, e := strconv.ParseBool(v)
		if e != nil {
			fail(k, e)
			return def
		}
		return b
	}

	s := Settings{
		ListenAddr:       str("GATEWAY_LISTEN", ":8080"),
		RedisURL:         str("REDIS_URL", "redis://localhost:6379"),
		DatabaseURL:      str("DATABASE_URL", ""),
		AdminToken:       str("ADMIN_TOKEN", ""),
		DeploymentsPath:  str("DEPLOYMENTS", "deployments.yaml"),
		Strategy:         str("FAILOVER_STRATEGY", "A"),
		HoldBackN:        num("HOLD_BACK_N", 8),
		ChanSize:         num("STREAM_CHAN_SIZE", 64),
		Instances:        num("GATEWAY_INSTANCES", 1),
		WriteTimeout:     dur("WRITE_TIMEOUT", 10*time.Second),
		FirstByteTimeout: dur("FIRST_BYTE_TIMEOUT", 5*time.Second),
		IdleTimeout:      dur("IDLE_TIMEOUT", 10*time.Second),
		ReservationTTL:   dur("RESERVATION_TTL", 15*time.Minute),
		LimiterMode:      str("LIMITER_MODE", "fail_closed"),
		Reservation:      boolean("BUDGET_RESERVATION", true),
		RetryRatio:       flt("RETRY_RATIO", 0.2),
		RetryFloor:       num("RETRY_FLOOR", 3),
		Routing:          str("ROUTING", "weighted"),
		Breaker: Breaker{
			Window:       dur("BREAKER_WINDOW", 10*time.Second),
			MinRequests:  num("BREAKER_MIN_REQUESTS", 5),
			FailureRatio: flt("BREAKER_FAILURE_RATIO", 0.5),
			Cooldown:     dur("BREAKER_COOLDOWN", 10*time.Second),
			MaxCooldown:  dur("BREAKER_MAX_COOLDOWN", 2*time.Minute),
			Probes:       num("BREAKER_PROBES", 3),
		},
	}
	if err != nil {
		return Settings{}, err
	}
	switch s.Strategy {
	case "A", "B", "C", "D":
	default:
		return Settings{}, fmt.Errorf("FAILOVER_STRATEGY: %q must be one of A, B, C, D", s.Strategy)
	}
	if s.FailoverOverrides, err = parseOverrides(os.Getenv("FAILOVER_OVERRIDES")); err != nil {
		return Settings{}, err
	}
	switch s.LimiterMode {
	case "fail_open", "fail_closed", "local_fraction":
	default:
		return Settings{}, fmt.Errorf("LIMITER_MODE: %q must be fail_open, fail_closed or local_fraction", s.LimiterMode)
	}
	switch s.Routing {
	case "weighted", "ewma":
	default:
		return Settings{}, fmt.Errorf("ROUTING: %q must be weighted or ewma", s.Routing)
	}
	if s.ChanSize <= 0 {
		return Settings{}, fmt.Errorf("STREAM_CHAN_SIZE: must be > 0")
	}
	if s.Instances <= 0 {
		return Settings{}, fmt.Errorf("GATEWAY_INSTANCES: must be > 0")
	}
	if err := s.Breaker.validate(); err != nil {
		return Settings{}, err
	}
	return s, nil
}

// parseOverrides reads FAILOVER_OVERRIDES: comma-separated model=Strategy
// pairs, e.g. "gpt-small=C,gpt-big=D".
func parseOverrides(v string) (map[string]string, error) {
	out := map[string]string{}
	if strings.TrimSpace(v) == "" {
		return out, nil
	}
	for _, pair := range strings.Split(v, ",") {
		model, st, ok := strings.Cut(strings.TrimSpace(pair), "=")
		model, st = strings.TrimSpace(model), strings.TrimSpace(st)
		if !ok || model == "" {
			return nil, fmt.Errorf("FAILOVER_OVERRIDES: %q must be model=Strategy", pair)
		}
		switch st {
		case "A", "B", "C", "D":
		default:
			return nil, fmt.Errorf("FAILOVER_OVERRIDES: %q: strategy must be one of A, B, C, D", pair)
		}
		if _, dup := out[model]; dup {
			return nil, fmt.Errorf("FAILOVER_OVERRIDES: model %q listed twice", model)
		}
		out[model] = st
	}
	return out, nil
}

func (b Breaker) validate() error {
	switch {
	case b.Window <= 0:
		return fmt.Errorf("BREAKER_WINDOW: must be > 0")
	case b.MinRequests <= 0:
		return fmt.Errorf("BREAKER_MIN_REQUESTS: must be > 0")
	case b.FailureRatio <= 0 || b.FailureRatio > 1:
		return fmt.Errorf("BREAKER_FAILURE_RATIO: must be in (0, 1]")
	case b.Cooldown <= 0:
		return fmt.Errorf("BREAKER_COOLDOWN: must be > 0")
	case b.MaxCooldown < b.Cooldown:
		return fmt.Errorf("BREAKER_MAX_COOLDOWN: must be >= BREAKER_COOLDOWN")
	case b.Probes <= 0:
		return fmt.Errorf("BREAKER_PROBES: must be > 0")
	}
	return nil
}
