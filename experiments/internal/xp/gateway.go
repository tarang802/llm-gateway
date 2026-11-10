package xp

import (
	"context"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/limiter"
	"github.com/tarang802/llm-gateway/internal/metrics"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// Model is the model name every experiment requests.
const Model = "gpt-small"

// Dep is a deployment.
type Dep = config.Deployment

// Deployment returns an OpenAI-style deployment of Model at url.
func Deployment(name, url string, weight int, priceIn, priceOut int64) config.Deployment {
	return config.Deployment{Name: name, Adapter: "openai", BaseURL: url, Model: Model, UpstreamModel: Model,
		Weight: weight, PriceIn: priceIn, PriceOut: priceOut, MaxContext: 16000}
}

// GatewayConfig assembles an in-process gateway from the real components.
// Nil Budget / Limiter leave that stage out; nil Auth accepts any key as
// one fixed tenant.
type GatewayConfig struct {
	Deployments []config.Deployment
	Strategy    proxy.Strategy
	Retry       *retry.Budget  // nil: no retries or failover
	Breaker     breaker.Config // zero: defaults
	Store       *ledger.Store  // auth source; nil: any key is tenant "xp"
	Budget      *budget.Manager
	Limiter     *limiter.Limiter
	Metrics     bool // register Prometheus metrics and serve /metrics
}

// Gateway is an in-process gateway on a loopback listener.
type Gateway struct {
	*httptest.Server
	Router *router.Router
}

// ChatURL is the chat completions endpoint.
func (g *Gateway) ChatURL() string { return g.URL + "/v1/chat/completions" }

// anyKey authenticates every request as one tenant with no rate limit.
type anyKey struct{}

func (anyKey) Tenant(context.Context, string) (ledger.Tenant, error) {
	return ledger.Tenant{ID: "xp", BudgetMicroUSD: 1 << 50, RPMLimit: 1 << 30}, nil
}

// NewGateway starts a gateway as cmd/gateway wires it, minus the reconciler.
func NewGateway(c GatewayConfig) *Gateway {
	rt := router.New(c.Deployments, func() *breaker.Breaker { return breaker.New(c.Breaker, time.Now) },
		rand.New(rand.NewSource(time.Now().UnixNano())), router.Weighted)
	var met *metrics.Metrics
	var mh http.Handler
	if c.Metrics {
		reg := prometheus.NewRegistry()
		reg.MustRegister(prometheusGo()...)
		met = metrics.New(reg)
		met.InitLimiter("fail_closed")
		mh = promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
	}
	tr := &http.Transport{MaxIdleConns: 10000, MaxIdleConnsPerHost: 10000, IdleConnTimeout: 90 * time.Second}
	p := proxy.New(proxy.Deps{
		Client:  upstream.NewClient(&http.Client{Transport: tr}, 5*time.Second, 10*time.Second),
		Router:  rt,
		Retry:   c.Retry,
		Metrics: met,
	}, proxy.Options{ChanSize: 64, Strategy: c.Strategy})
	deps := api.Deps{
		Proxy: p, Router: rt, WriteTimeout: 10 * time.Second,
		Metrics: met, MetricsHandler: mh,
	}
	if c.Store != nil {
		deps.Auth = auth.New(c.Store, 30*time.Second, time.Now)
	} else {
		deps.Auth = anyKey{}
	}
	if c.Budget != nil {
		deps.Budget = c.Budget
	}
	if c.Limiter != nil {
		deps.Limiter = c.Limiter
	}
	return &Gateway{Server: httptest.NewServer(api.NewServer(deps)), Router: rt}
}

func prometheusGo() []prometheus.Collector {
	return []prometheus.Collector{collectors.NewGoCollector()}
}
