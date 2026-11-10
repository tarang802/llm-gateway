// Command fallback measures request success against an injected fault rate
// (503 before the first byte), with one deployment and with a second one to
// fall back to. The gateway runs with its default breaker and retry budget,
// and once more with the retry budget opened wide to show what it costs.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/experiments/internal/xp"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/retry"
)

var (
	rps      = flag.Float64("rps", 100, "offered requests per second (open loop)")
	duration = flag.Duration("duration", 10*time.Second, "run length per cell")
	latency  = flag.Duration("latency", 20*time.Millisecond, "fake provider time to first token")
)

type variant struct {
	name     string
	fallback bool
	retry    func() *retry.Budget
	breaker  breaker.Config
}

func main() {
	flag.Parse()
	ctx := context.Background()
	variants := []variant{
		{"one deployment", false, func() *retry.Budget { return retry.NewBudget(0.2, 3, 10*time.Second, nil) }, breaker.Config{}},
		{"with fallback, default retry budget", true, func() *retry.Budget { return retry.NewBudget(0.2, 3, 10*time.Second, nil) }, breaker.Config{}},
		{"with fallback, retry budget off", true, func() *retry.Budget { return retry.NewBudget(100, 1000, 10*time.Second, nil) }, breaker.Config{}},
		{"with fallback, breakers never open", true, func() *retry.Budget { return retry.NewBudget(0.2, 3, 10*time.Second, nil) },
			breaker.Config{FailureRatio: 2, MinRequests: 1 << 30}},
	}
	var rows [][]string
	seed := int64(1)
	for _, p := range []float64{0, .1, .2, .3, .4, .5} {
		row := []string{fmt.Sprintf("%.0f%%", 100*p), xp.F(100*(1-p), 1), xp.F(100*(1-p*p), 1)}
		for _, v := range variants {
			ok, noHealthy, n, err := run(ctx, p, v, seed)
			seed += 2
			if err != nil {
				xp.Die("p=%v %s: %v", p, v.name, err)
			}
			cellText := xp.Pct(ok, n)
			if noHealthy > 0 {
				cellText += " (503: " + xp.Pct(noHealthy, n) + ")"
			}
			row = append(row, cellText)
		}
		rows = append(rows, row)
	}
	fmt.Println(xp.Header())
	fmt.Println()
	fmt.Printf("Each deployment answers 503 before the first byte with probability p (independent per deployment, seeded). "+
		"Open-loop load of %.0f requests/s for %v per cell (%d requests). Default breaker (opens at ≥50%% failures over ≥5 requests "+
		"in 10s, 10s cooldown) and default retry budget (retries ≤ 20%% of first attempts + 3/s over a 10s window). "+
		"Success = stream ended with `[DONE]`.\n\n", *rps, *duration, int(duration.Seconds()**rps))
	fmt.Print(xp.Table([]string{"fault rate p", "ideal, one deployment (1−p) %", "ideal, with fallback (1−p²) %",
		"one deployment %", "with fallback %", "with fallback, retry budget off %", "with fallback, breakers never open %"}, rows))
	fmt.Println()
	fmt.Println("In brackets: the share of requests answered 503 `no_healthy_deployment` because no breaker admitted traffic. " +
		"The default retry budget pays for retries on at most 20% of first attempts plus 30 per 10s window (about 23% of " +
		"requests at this rate). \"Retry budget off\" sets the ratio to 100; \"breakers never open\" keeps the default retry " +
		"budget but makes the breakers ignore failures.")
}

func run(ctx context.Context, p float64, v variant, seed int64) (ok, noHealthy, n int, err error) {
	fa := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Latency: *latency, Rate5xx: p, Seed: seed}))
	defer fa.Close()
	deps := []xp.Dep{xp.Deployment("a", fa.URL, 1, 0, 0)}
	if v.fallback {
		fb := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Latency: *latency, Rate5xx: p, Seed: seed + 1}))
		defer fb.Close()
		deps = append(deps, xp.Deployment("b", fb.URL, 1, 0, 0))
	}
	gw := xp.NewGateway(xp.GatewayConfig{Deployments: deps, Retry: v.retry(), Breaker: v.breaker})
	defer gw.Close()

	hc := xp.Client()
	body := xp.Body(xp.Model, 8)
	total := int(duration.Seconds() * *rps)
	step := time.Duration(float64(time.Second) / *rps)
	results := make([]xp.Result, total)
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < total; i++ {
		time.Sleep(time.Until(start.Add(time.Duration(i) * step)))
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = xp.Stream(ctx, hc, gw.ChatURL(), "", body)
		}(i)
	}
	wg.Wait()
	for _, r := range results {
		if r.OK() {
			ok++
		}
		if r.Status == 503 {
			noHealthy++
		}
	}
	return ok, noHealthy, total, nil
}
