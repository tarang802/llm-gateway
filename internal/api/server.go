// Package api is the gateway's HTTP surface.
package api

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/limiter"
	"github.com/tarang802/llm-gateway/internal/metrics"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// Deps are the API's collaborators.
type Deps struct {
	// Auth resolves the Authorization header of a chat request to a tenant.
	Auth interface {
		Tenant(ctx context.Context, authorizationHeader string) (ledger.Tenant, error)
	}
	// Limiter rate-limits each authenticated tenant; nil disables limiting.
	Limiter interface {
		Allow(ctx context.Context, tenant string, rpm, burst int) (limiter.Decision, error)
	}
	// Budget reserves money before the upstream call and settles it after;
	// nil disables budgeting (and max_tokens clamping).
	Budget interface {
		Reserve(ctx context.Context, req budget.ReserveReq) (*budget.Reservation, error)
		Extend(ctx context.Context, r *budget.Reservation, extra int64) error
		Settle(ctx context.Context, r *budget.Reservation, actual int64, provider string) (int64, error)
		Release(ctx context.Context, r *budget.Reservation) error
	}
	Proxy        *proxy.Proxy
	Router       *router.Router
	AdminToken   string        // bearer token for /admin; empty disables it
	WriteTimeout time.Duration // per-chunk client write deadline
	// Health checks the dependencies /readyz and /healthz report; nil answers
	// a plain ok.
	Health *HealthChecks
	// Metrics records request-level metrics; nil records nothing.
	Metrics *metrics.Metrics
	// MetricsHandler serves GET /metrics; nil leaves the route unregistered.
	MetricsHandler http.Handler
	// Tracer starts the server span of each chat request; nil uses the
	// global provider (a no-op unless telemetry.Setup installed one).
	Tracer trace.Tracer
}

type server struct {
	deps Deps
}

// NewServer returns the gateway's HTTP handler.
func NewServer(deps Deps) http.Handler {
	if deps.Tracer == nil {
		deps.Tracer = otel.Tracer("github.com/tarang802/llm-gateway/internal/api")
	}
	s := &server{deps: deps}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", s.handleChat)
	mux.HandleFunc("GET /livez", s.handleLive)
	mux.HandleFunc("GET /readyz", s.handleHealth)
	mux.HandleFunc("GET /healthz", s.handleHealth) // same as /readyz
	mux.HandleFunc("GET /admin/deployments", s.handleAdminDeployments)
	if deps.MetricsHandler != nil {
		mux.Handle("GET /metrics", deps.MetricsHandler)
	}
	return mux
}

// HealthChecks probe the stores the gateway depends on. A nil check counts
// as healthy.
type HealthChecks struct {
	Redis    func(ctx context.Context) error
	Postgres func(ctx context.Context) error
}

// healthTimeout bounds each dependency check.
const healthTimeout = time.Second

// handleLive answers whether the process is serving. It checks no
// dependency, so a Redis or Postgres outage does not get the process
// restarted by a liveness probe.
func (s *server) handleLive(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// handleHealth answers whether the gateway can serve requests: 503 when
// Redis or Postgres is unreachable.
func (s *server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	h := s.deps.Health
	if h == nil {
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}
	var redisErr, pgErr error
	var wg sync.WaitGroup
	check := func(f func(context.Context) error, out *error) {
		defer wg.Done()
		if f == nil {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), healthTimeout)
		defer cancel()
		*out = f(ctx)
	}
	wg.Add(2)
	go check(h.Redis, &redisErr)
	go check(h.Postgres, &pgErr)
	wg.Wait()

	status := func(err error) string {
		if err != nil {
			return "down"
		}
		return "ok"
	}
	if redisErr != nil || pgErr != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_, _ = fmt.Fprintf(w, `{"redis":%q,"postgres":%q}`, status(redisErr), status(pgErr))
}
