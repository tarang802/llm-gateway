// Package api is the gateway's HTTP surface.
package api

import (
	"context"
	"net/http"
	"time"

	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/limiter"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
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
}

type server struct {
	deps Deps
}

// NewServer returns the gateway's HTTP handler.
func NewServer(deps Deps) http.Handler {
	s := &server{deps: deps}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", s.handleChat)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /admin/deployments", s.handleAdminDeployments)
	return mux
}

func (s *server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}
