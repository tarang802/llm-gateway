// Command gateway serves the OpenAI-style streaming endpoint in front of the
// configured deployments.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/limiter"
	"github.com/tarang802/llm-gateway/internal/metrics"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/reconciler"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/telemetry"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("gateway failed", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	settings, err := config.FromEnv()
	if err != nil {
		return err
	}
	deployments, err := config.Load(settings.DeploymentsPath)
	if err != nil {
		return err
	}

	// Tracing is off (no-op provider) unless an OTLP endpoint is set.
	otlpEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	shutdownTracing, err := telemetry.Setup(context.Background(), otlpEndpoint)
	if err != nil {
		return err
	}
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTracing(sctx); err != nil {
			log.Warn("flushing traces failed", "err", err)
		}
	}()
	if otlpEndpoint != "" {
		ep := "(unparseable)"
		if u, err := url.Parse(otlpEndpoint); err == nil {
			ep = u.Redacted()
		}
		log.Info("tracing enabled", "otlp_endpoint", ep)
	}

	if settings.DatabaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	store, err := ledger.Open(context.Background(), settings.DatabaseURL)
	if err != nil {
		return fmt.Errorf("open ledger: %w", err)
	}
	defer store.Close()
	if err := store.Migrate(context.Background()); err != nil {
		return fmt.Errorf("migrate ledger: %w", err)
	}
	ropt, err := redis.ParseURL(settings.RedisURL)
	if err != nil {
		return fmt.Errorf("REDIS_URL: %w", err)
	}
	ropt.MaxRetries = -1 // fail fast: the limiter's mode decides what an outage means
	// Without this go-redis ignores context deadlines on an established
	// connection and waits its 3 s ReadTimeout on a hung Redis.
	ropt.ContextTimeoutEnabled = true
	// Keep a few connections open so a burst after startup does not dial
	// (and resolve DNS) inside the limiter's 200 ms budget.
	ropt.MinIdleConns = 16
	rdb := redis.NewClient(ropt)
	defer rdb.Close()
	pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rdb.Ping(pctx).Err(); err != nil {
		// Not fatal: the limiter mode and the budget's fail-closed path
		// decide what an outage means.
		log.Warn("redis not reachable at startup", "err", err)
	}
	pcancel()
	mode, err := limiter.ParseMode(settings.LimiterMode)
	if err != nil {
		return err
	}
	lim := limiter.New(rdb, mode, settings.Instances)
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	met := metrics.New(reg)
	met.InitLimiter(settings.LimiterMode)
	authn := auth.New(store, 30*time.Second, time.Now)
	budgets := budget.NewManager(store, rdb, settings.ReservationTTL, settings.Reservation)
	met.ObserveOverReserve(budgets.OverReserveCount)
	met.ObserveLateSettle(budgets.LateSettleCount)
	lctx, lcancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := budgets.EnsureLoaded(lctx); err != nil {
		// Not fatal: reservations fail closed (503) and retry the rebuild
		// until Redis is back.
		log.Warn("budget counters not loaded at startup", "err", err)
	}
	lcancel()
	if !settings.Reservation {
		log.Warn("budget reservation is OFF (check-then-spend): tenants can overspend under concurrency")
	}

	// No overall client timeout: streams are long-lived and bounded by the
	// per-stream first-byte and idle timeouts instead.
	// Keep idle upstream connections for reuse. The default of two per host
	// makes every stream beyond the second open and later close its own
	// connection, which adds a TCP handshake per request and, at a few
	// hundred requests per second, fills the host's ephemeral ports with
	// TIME_WAIT sockets.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 1024
	tr.MaxIdleConnsPerHost = 256
	client := upstream.NewClient(&http.Client{Transport: tr}, settings.FirstByteTimeout, settings.IdleTimeout)
	policy := router.Weighted
	if settings.Routing == "ewma" {
		policy = router.EWMA
	}
	rt := router.New(deployments, func() *breaker.Breaker { return breaker.New(breakerConfig(settings.Breaker), time.Now) },
		rand.New(rand.NewSource(time.Now().UnixNano())), policy)
	overrides := make(map[string]proxy.Strategy, len(settings.FailoverOverrides))
	for model, st := range settings.FailoverOverrides {
		overrides[model] = proxy.Strategy(st) // validated by config.FromEnv
	}
	p := proxy.New(proxy.Deps{
		Client:  client,
		Router:  rt,
		Retry:   retry.NewBudget(settings.RetryRatio, settings.RetryFloor, 10*time.Second, time.Now),
		Metrics: met,
	}, proxy.Options{
		ChanSize:  settings.ChanSize,
		Strategy:  proxy.Strategy(settings.Strategy),
		Overrides: overrides,
		HoldBackN: settings.HoldBackN,
	})
	met.ObserveBreakers(rt.Snapshot)
	handler := api.NewServer(api.Deps{Auth: authn, Limiter: lim, Budget: budgets, Proxy: p, Router: rt, AdminToken: settings.AdminToken, WriteTimeout: settings.WriteTimeout,
		Health: &api.HealthChecks{
			Redis:    func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
			Postgres: func(ctx context.Context) error { return store.Pool().Ping(ctx) },
		},
		Metrics:        met,
		MetricsHandler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}),
	})

	srv := newHTTPServer(settings.ListenAddr, handler)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rctx, rcancel := context.WithCancel(ctx)
	rdone := make(chan struct{})
	go func() {
		defer close(rdone)
		rec := reconciler.New(store, budgets, 30*time.Second, time.Now)
		rec.SetMetrics(met)
		rec.Run(rctx)
	}()
	defer func() { rcancel(); <-rdone }()

	ln, err := net.Listen("tcp", settings.ListenAddr)
	if err != nil {
		return err
	}
	log.Info("gateway listening", "addr", ln.Addr().String(), "deployments", len(deployments))
	// On SIGINT/SIGTERM: stop accepting, let requests finish for up to 10 s,
	// then cancel the rest and wait for their budget settlement. Serve
	// returns only after that, so the deferred Redis and Postgres closes run
	// after the last handler.
	err = api.Serve(ctx, srv, ln, 10*time.Second)
	if ctx.Err() != nil {
		log.Info("shut down")
	}
	return err
}

// newHTTPServer sets the client-side timeouts. There is deliberately no
// ReadTimeout or WriteTimeout: net/http cancels the request context when a
// ReadTimeout expires, which would cut long streams. Slow readers are
// handled per chunk by WRITE_TIMEOUT instead.
func newHTTPServer(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second, // idle keep-alive connections
	}
}

func breakerConfig(b config.Breaker) breaker.Config {
	return breaker.Config{
		Window:       b.Window,
		MinRequests:  b.MinRequests,
		FailureRatio: b.FailureRatio,
		Cooldown:     b.Cooldown,
		MaxCooldown:  b.MaxCooldown,
		Probes:       b.Probes,
	}
}
