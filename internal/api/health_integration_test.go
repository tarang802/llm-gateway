//go:build integration

package api_test

import (
	"context"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/metrics"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/testenv"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func TestHealthzReportsRedisDown(t *testing.T) {
	addr := os.Getenv("TOXIPROXY_REDIS_ADDR")
	if addr == "" {
		t.Fatal("TOXIPROXY_REDIS_ADDR is not set (e.g. 127.0.0.1:26379)")
	}
	store := testenv.Postgres(t)
	rdb := testenv.RedisVia(t, addr)
	toxi := testenv.Toxiproxy(t)

	gw := healthGateway(t, &api.HealthChecks{
		Redis:    func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
		Postgres: func(ctx context.Context) error { return store.Pool().Ping(ctx) },
	})

	code, body := get(t, gw.URL+"/healthz")
	if code != 200 || body != `{"redis":"ok","postgres":"ok"}` {
		t.Fatalf("healthy: got %d %s", code, body)
	}

	toxi.Disable("redis")
	start := time.Now()
	code, body = get(t, gw.URL+"/healthz")
	if code != 503 || body != `{"redis":"down","postgres":"ok"}` {
		t.Fatalf("redis down: got %d %s", code, body)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("health check took %v with Redis down", d)
	}

	toxi.Enable("redis")
	code, body = get(t, gw.URL+"/healthz")
	if code != 200 || body != `{"redis":"ok","postgres":"ok"}` {
		t.Fatalf("recovered: got %d %s", code, body)
	}
}

func TestBudgetMetricsFollowLedger(t *testing.T) {
	store := testenv.Postgres(t)
	rdb := testenv.Redis(t)
	tn, key := testenv.Tenant(t, store, g1Budget, 100000)
	up := httptest.NewServer(fakeprovider.New(fakeprovider.Options{}))
	t.Cleanup(up.Close)
	_ = tn
	ds := []config.Deployment{{
		Name: "fake", Adapter: "openai", BaseURL: up.URL, Model: "gpt-small", UpstreamModel: "gpt-small",
		Weight: 1, PriceIn: g1PriceIn, PriceOut: g1PriceOut, MaxContext: 1000,
	}}
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	rt := router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	p := proxy.New(proxy.Deps{
		Client:  upstream.NewClient(&http.Client{}, 10*time.Second, 10*time.Second),
		Router:  rt,
		Metrics: m,
	}, proxy.Options{ChanSize: 64})
	bm := budget.NewManager(store, rdb, 2*time.Minute, true)
	m.ObserveOverReserve(bm.OverReserveCount)
	gw := httptest.NewServer(api.NewServer(api.Deps{
		Proxy: p, Router: rt, WriteTimeout: 5 * time.Second,
		Auth: auth.New(store, 30*time.Second, time.Now), Budget: bm,
		Metrics: m, MetricsHandler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}),
	}))
	t.Cleanup(gw.Close)

	req, _ := http.NewRequest("POST", gw.URL+"/v1/chat/completions", strings.NewReader(g1Body))
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	_, body := get(t, gw.URL+"/metrics")
	for _, want := range []string{
		`gateway_budget_micro_usd_total{kind="reserved"} 300`,
		`gateway_budget_micro_usd_total{kind="settled"} 291`,
		`gateway_requests_total{outcome="ok"} 1`,
		"gateway_budget_settle_over_reserve_total 0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape lacks %q", want)
		}
	}
}
