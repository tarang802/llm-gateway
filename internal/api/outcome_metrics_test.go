package api_test

import (
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/limiter"
	"github.com/tarang802/llm-gateway/internal/metrics"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func metricsGateway(t *testing.T, l *fakeLimiter) *httptest.Server {
	t.Helper()
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	m.InitLimiter("fail_open")
	rt := router.New(nil, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	p := proxy.New(proxy.Deps{Client: upstream.NewClient(&http.Client{}, time.Second, time.Second), Router: rt, Metrics: m}, proxy.Options{})
	deps := api.Deps{
		Proxy:  p,
		Router: rt, Auth: stubAuth{}, Metrics: m,
		MetricsHandler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}),
	}
	if l != nil {
		deps.Limiter = l
	}
	gw := httptest.NewServer(api.NewServer(deps))
	t.Cleanup(gw.Close)
	return gw
}

func TestRequestOutcomesAndLimiterDecisionsCounted(t *testing.T) {
	l := &fakeLimiter{dec: limiter.Decision{Allowed: false, RetryAfter: time.Second}}
	gw := metricsGateway(t, l)

	if resp, err := postAuth(gw.URL, streamBody, ""); err != nil {
		t.Fatal(err)
	} else {
		resp.Body.Close()
	}
	if resp, err := postKey(gw.URL, streamBody); err != nil {
		t.Fatal(err)
	} else {
		resp.Body.Close()
	}
	l.mu.Lock()
	l.dec = limiter.Decision{Allowed: true, Degraded: true}
	l.mu.Unlock()
	// Allowed but the model is unknown: a client error.
	if resp, err := postKey(gw.URL, streamBody); err != nil {
		t.Fatal(err)
	} else {
		resp.Body.Close()
	}

	_, body := get(t, gw.URL+"/metrics")
	for _, want := range []string{
		`gateway_requests_total{outcome="unauthorized"} 1`,
		`gateway_requests_total{outcome="rate_limited"} 1`,
		`gateway_limiter_decisions_total{mode="fail_open",result="denied"} 1`,
		`gateway_limiter_decisions_total{mode="fail_open",result="degraded_allowed"} 1`,
		`gateway_requests_total{outcome="client_error"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape lacks %q", want)
		}
	}
}
