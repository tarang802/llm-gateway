package api_test

import (
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// TestRetriesWithinBudget is G5: against flapping providers the gateway's
// retries never exceed ratio x attempts + floor x window at any sample.
func TestRetriesWithinBudget(t *testing.T) {
	const (
		ratio    = 0.2
		floor    = 3
		window   = 10 * time.Second
		requests = 2000
		workers  = 50
	)
	var ds []config.Deployment
	for i, name := range []string{"a", "b"} {
		fp := fakeprovider.New(fakeprovider.Options{Rate5xx: 0.5, Latency: 100 * time.Millisecond, Seed: int64(i + 1)})
		up := httptest.NewServer(fp)
		t.Cleanup(up.Close)
		ds = append(ds, config.Deployment{Name: name, Adapter: "openai", BaseURL: up.URL, Model: "gpt-small",
			UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000})
	}
	// Keep breakers closed so load stays on the providers for the whole run.
	rt := router.New(ds, func() *breaker.Breaker {
		return breaker.New(breaker.Config{MinRequests: 1 << 30}, time.Now)
	}, rand.New(rand.NewSource(1)), router.Weighted)
	budget := retry.NewBudget(ratio, floor, window, nil)
	p := proxy.New(proxy.Deps{
		Client: upstream.NewClient(&http.Client{}, 2*time.Second, 2*time.Second),
		Router: rt,
		Retry:  budget,
	}, proxy.Options{ChanSize: 64})
	gw := httptest.NewServer(api.NewServer(api.Deps{Proxy: p, Router: rt, WriteTimeout: 5 * time.Second}))
	t.Cleanup(gw.Close)

	check := func(when string) (int, int) {
		a, r := budget.Stats()
		if limit := ratio*float64(a) + float64(floor)*window.Seconds(); float64(r) > limit {
			t.Errorf("%s: retries %d > %.1f (0.2 x %d attempts + %d x %.0fs)", when, r, limit, a, floor, window.Seconds())
		}
		return a, r
	}

	done := make(chan struct{})
	var sampler sync.WaitGroup
	sampler.Add(1)
	go func() {
		defer sampler.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				check("sample")
			}
		}
	}()

	var next, ok atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next.Add(1) <= requests {
				resp, err := http.Post(gw.URL+"/v1/chat/completions", "application/json",
					strings.NewReader(streamBody))
				if err != nil {
					t.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode == 200 {
					ok.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	close(done)
	sampler.Wait()
	a, r := check("final")
	t.Logf("attempts=%d retries=%d ok=%d/%d", a, r, ok.Load(), requests)
	if r == 0 {
		t.Fatal("no retries happened; test is not exercising the budget")
	}
	// Retries help: with two 50%-flapping deployments and a budget, more than
	// half of the requests must succeed.
	if ok.Load() <= requests/2 {
		t.Fatalf("only %d/%d succeeded", ok.Load(), requests)
	}
}
