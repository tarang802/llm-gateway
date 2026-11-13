package api_test

import (
	"context"
	"errors"
	"io"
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
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/metrics"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func healthGateway(t *testing.T, h *api.HealthChecks) *httptest.Server {
	t.Helper()
	rt := router.New(nil, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	gw := httptest.NewServer(api.NewServer(api.Deps{Router: rt, Health: h}))
	t.Cleanup(gw.Close)
	return gw
}

func TestHealthzNilChecksIsOK(t *testing.T) {
	gw := healthGateway(t, nil)
	code, body := get(t, gw.URL+"/healthz")
	if code != 200 || body != `{"status":"ok"}` {
		t.Fatalf("got %d %s", code, body)
	}
}

func TestHealthzBothOK(t *testing.T) {
	ok := func(context.Context) error { return nil }
	gw := healthGateway(t, &api.HealthChecks{Redis: ok, Postgres: ok})
	code, body := get(t, gw.URL+"/healthz")
	if code != 200 || body != `{"redis":"ok","postgres":"ok"}` {
		t.Fatalf("got %d %s", code, body)
	}
}

func TestHealthzReportsFailingDependency(t *testing.T) {
	ok := func(context.Context) error { return nil }
	bad := func(context.Context) error { return errors.New("boom") }
	cases := []struct {
		h    api.HealthChecks
		want string
	}{
		{api.HealthChecks{Redis: bad, Postgres: ok}, `{"redis":"down","postgres":"ok"}`},
		{api.HealthChecks{Redis: ok, Postgres: bad}, `{"redis":"ok","postgres":"down"}`},
		{api.HealthChecks{Redis: bad, Postgres: bad}, `{"redis":"down","postgres":"down"}`},
	}
	for _, c := range cases {
		h := c.h
		gw := healthGateway(t, &h)
		code, body := get(t, gw.URL+"/healthz")
		if code != 503 || body != c.want {
			t.Fatalf("got %d %s, want 503 %s", code, body, c.want)
		}
	}
}

func TestHealthzTimesOutSlowCheck(t *testing.T) {
	hang := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	ok := func(context.Context) error { return nil }
	gw := healthGateway(t, &api.HealthChecks{Redis: hang, Postgres: ok})
	start := time.Now()
	code, body := get(t, gw.URL+"/healthz")
	if code != 503 || body != `{"redis":"down","postgres":"ok"}` {
		t.Fatalf("got %d %s", code, body)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("health check took %v", d)
	}
}

func TestMetricsExposed(t *testing.T) {
	up := httptest.NewServer(fakeprovider.New(fakeprovider.Options{}))
	t.Cleanup(up.Close)
	ds := []config.Deployment{{
		Name: "fake", Adapter: "openai", BaseURL: up.URL, Model: "gpt-small",
		UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000,
	}}
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	rt := router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	m.ObserveBreakers(rt.Snapshot)
	m.ObserveOverReserve(func() int64 { return 0 })
	m.InitLimiter("fail_open")
	p := proxy.New(proxy.Deps{
		Client:  upstream.NewClient(&http.Client{}, 2*time.Second, 2*time.Second),
		Router:  rt,
		Retry:   retry.NewBudget(0.2, 3, 10*time.Second, time.Now),
		Metrics: m,
	}, proxy.Options{ChanSize: 64})
	gw := httptest.NewServer(api.NewServer(api.Deps{
		Proxy: p, Router: rt, WriteTimeout: 5 * time.Second, Auth: stubAuth{},
		Metrics: m, MetricsHandler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}),
	}))
	t.Cleanup(gw.Close)

	resp, err := postKey(gw.URL, streamBody)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}

	code, body := get(t, gw.URL+"/metrics")
	if code != 200 {
		t.Fatalf("/metrics status %d", code)
	}
	for _, name := range []string{
		"gateway_requests_total", "gateway_ttft_seconds", "gateway_stream_duration_seconds",
		"gateway_active_streams", "gateway_breaker_state", "gateway_retries_total",
		"gateway_retry_budget_denied_total", "gateway_limiter_decisions_total",
		"gateway_budget_micro_usd_total", "gateway_slow_client_disconnects_total",
		"gateway_budget_settle_over_reserve_total",
	} {
		if !strings.Contains(body, "\n"+name) && !strings.HasPrefix(body, name) {
			t.Errorf("metric %s missing from scrape", name)
		}
	}
	for _, want := range []string{
		`gateway_requests_total{outcome="ok"} 1`,
		"gateway_ttft_seconds_count 1",
		"gateway_stream_duration_seconds_count 1",
		"gateway_active_streams 0",
		`gateway_breaker_state{deployment="fake"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape lacks %q", want)
		}
	}
}

// TestLivezIgnoresDependencies: liveness must stay 200 when Redis or
// Postgres is down, or an orchestrator would restart healthy processes.
func TestLivezIgnoresDependencies(t *testing.T) {
	bad := func(context.Context) error { return errors.New("boom") }
	gw := healthGateway(t, &api.HealthChecks{Redis: bad, Postgres: bad})
	code, body := get(t, gw.URL+"/livez")
	if code != 200 || body != `{"status":"ok"}` {
		t.Fatalf("livez: got %d %s", code, body)
	}
}

// TestReadyzReportsDependencies: readiness is what /healthz reports.
func TestReadyzReportsDependencies(t *testing.T) {
	ok := func(context.Context) error { return nil }
	bad := func(context.Context) error { return errors.New("boom") }
	gw := healthGateway(t, &api.HealthChecks{Redis: bad, Postgres: ok})
	for _, path := range []string{"/readyz", "/healthz"} {
		code, body := get(t, gw.URL+path)
		if code != 503 || body != `{"redis":"down","postgres":"ok"}` {
			t.Fatalf("%s: got %d %s", path, code, body)
		}
	}
}
