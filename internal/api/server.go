// Package api is the gateway's HTTP surface.
package api

import (
	"net/http"
	"time"

	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
)

// Deps are the API's collaborators.
type Deps struct {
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
