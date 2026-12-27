//go:build integration

package api_test

import (
	"context"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/sse"
	"github.com/tarang802/llm-gateway/internal/testenv"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// TestStrategyCExtendsAndSettlesBoth runs strategy C end to end: deployment a
// drops after 5 tokens, b continues. The client sees one uninterrupted
// stream, the reservation grows by the continuation's max cost, and settle
// charges both deployments.
//
// Prices: 1000 µ$/1k tokens in and out (1 µ$ per token) on both.
//
//	request: one user message "hi", max_tokens 16
//	est_input(orig)         = 2 + 8                 = 10
//	reserve                 = 10 + 16               = 26
//	continuation messages   = "hi" + 40-char prefix → est_input = 10 + 40 + 8 = 58
//	continuation max_tokens = 16 − 5 + 5 (overlap)  = 16
//	extend                  = 58 + 16               = 74  → reserved 100
//	a (dropped, no usage)   = est 10 + 40 output bytes = 50
//	b (fake usage)          = prompt ceil(42/4) = 11, completion 16 = 27
//	settled                 = 50 + 27               = 77
func TestStrategyCExtendsAndSettlesBoth(t *testing.T) {
	store := testenv.Postgres(t)
	rdb := testenv.Redis(t)
	tn, key := testenv.Tenant(t, store, 10_000, 100000)

	fa := fakeprovider.New(fakeprovider.Options{DropAfterK: 5, TokensPerSec: 100})
	fb := fakeprovider.New(fakeprovider.Options{})
	ua, ub := httptest.NewServer(fa), httptest.NewServer(fb)
	t.Cleanup(ua.Close)
	t.Cleanup(ub.Close)
	d := func(name, url string, w int) config.Deployment {
		return config.Deployment{Name: name, Adapter: "openai", BaseURL: url, Model: "gpt-small", UpstreamModel: "gpt-small",
			Weight: w, PriceIn: 1000, PriceOut: 1000, MaxContext: 1000}
	}
	ds := []config.Deployment{d("a", ua.URL, 1_000_000), d("b", ub.URL, 1)}
	rt := router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	p := proxy.New(proxy.Deps{
		Client: upstream.NewClient(&http.Client{}, 5*time.Second, 5*time.Second),
		Router: rt,
		Retry:  retry.NewBudget(0.2, 3, 10*time.Second, nil),
	}, proxy.Options{Strategy: proxy.StrategyC, Sleep: func(int) time.Duration { return 0 }})
	m := budget.NewManager(store, rdb, 2*time.Minute, true)
	gw := httptest.NewServer(api.NewServer(api.Deps{
		Proxy: p, Router: rt, WriteTimeout: 5 * time.Second,
		Auth: auth.New(store, 30*time.Second, time.Now), Budget: m,
	}))
	t.Cleanup(gw.Close)

	req, _ := http.NewRequest("POST", gw.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"gpt-small","stream":true,"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("status %d: %s", resp.StatusCode, b)
	}
	var text strings.Builder
	rd := sse.NewReader(resp.Body, 1<<20)
	done := false
	for {
		ev, err := rd.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if ev.Name == "error" {
			t.Fatalf("error frame: %s", ev.Data)
		}
		if string(ev.Data) == "[DONE]" {
			done = true
			continue
		}
		text.WriteString(contentOf(t, string(ev.Data)))
	}
	if !done {
		t.Fatal("no [DONE]")
	}
	if text.String() != tokens(16) {
		t.Fatalf("client text %q, want %q", text.String(), tokens(16))
	}

	var reserved, settled int64
	var status, provider string
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := store.Pool().QueryRow(context.Background(),
			`select reserved_micro_usd, coalesce(settled_micro_usd, 0), status, coalesce(provider, '') from ledger where tenant_id = $1`,
			tn.ID).Scan(&reserved, &settled, &status, &provider)
		if err != nil {
			t.Fatal(err)
		}
		if status != "reserved" || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if status != "settled" || reserved != 100 || settled != 77 {
		t.Fatalf("ledger: status %s reserved %d settled %d, want settled 100/77", status, reserved, settled)
	}
	if provider != "a,b" {
		t.Fatalf("provider %q, want a,b", provider)
	}
	if n := fb.Stats().Requests; n != 1 {
		t.Fatalf("b got %d requests", n)
	}
}
