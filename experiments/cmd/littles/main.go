// Command littles checks Little's Law on the gateway: under steady open-loop
// load, the mean of the gateway_active_streams gauge (sampled from /metrics)
// should equal throughput × mean time in system.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/experiments/internal/xp"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/limiter"
)

var (
	rates    = flag.String("rates", "50,200,500", "offered requests per second, comma-separated")
	warmup   = flag.Duration("warmup", 3*time.Second, "load before measuring")
	window   = flag.Duration("window", 30*time.Second, "measurement window")
	sample   = flag.Duration("sample", 50*time.Millisecond, "gauge sampling interval")
	latency  = flag.Duration("latency", 50*time.Millisecond, "fake provider time to first token")
	tps      = flag.Float64("tps", 200, "fake provider tokens per second")
	maxToken = flag.Int("max-tokens", 20, "max_tokens per request")
)

func main() {
	flag.Parse()
	ctx := context.Background()
	schema, err := xp.NewSchema(ctx)
	if err != nil {
		xp.Die("postgres: %v", err)
	}
	defer schema.Close()
	rdb, err := xp.Redis("")
	if err != nil {
		xp.Die("redis: %v", err)
	}
	defer rdb.Close()
	fp := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Latency: *latency, TokensPerSec: *tps}))
	defer fp.Close()

	var rows [][]string
	for _, f := range strings.Split(*rates, ",") {
		rate, err := strconv.ParseFloat(strings.TrimSpace(f), 64)
		if err != nil {
			xp.Die("-rates: %v", err)
		}
		_, key, err := schema.Tenant(ctx, 1<<50, 1<<30)
		if err != nil {
			xp.Die("tenant: %v", err)
		}
		gw := xp.NewGateway(xp.GatewayConfig{
			Deployments: []xp.Dep{xp.Deployment("fake", fp.URL, 1, 150, 600)},
			Store:       schema.Store,
			Budget:      budget.NewManager(schema.Store, rdb, 2*time.Minute, true),
			Limiter:     limiter.New(rdb, limiter.FailClosed, 1),
			Metrics:     true,
		})
		r, err := measure(ctx, gw, key, rate)
		gw.Close()
		if err != nil {
			xp.Die("rate %v: %v", rate, err)
		}
		rows = append(rows, []string{
			xp.F(rate, 0), xp.F(r.lambda, 1), xp.F(r.l, 2),
			xp.Ms(r.wClient, 1), xp.Ms(r.wHandler, 1),
			xp.F(r.lambda*r.wClient.Seconds(), 2), xp.F(r.l/(r.lambda*r.wClient.Seconds()), 3),
			xp.F(r.lambda*r.wHandler.Seconds(), 2), xp.F(r.l/(r.lambda*r.wHandler.Seconds()), 3),
			fmt.Sprint(r.samples), fmt.Sprint(r.n),
		})
	}
	fmt.Println(xp.Header())
	fmt.Println()
	fmt.Printf("Full request path in process: API-key auth (Postgres, cached), Redis limiter, budget reserve/settle (Postgres + Redis), "+
		"proxy to the fake provider (%v to first token, %.0f tokens/s, %d tokens). Open-loop arrivals at a fixed rate; %v warm-up, then a %v window. "+
		"L is the mean of gateway_active_streams scraped from /metrics every %v. λ is completed requests per second in the window. "+
		"W(client) is the mean client-side time from send to `[DONE]`; W(handler) is the mean of gateway_stream_duration_seconds over the window.\n\n",
		*latency, *tps, *maxToken, *warmup, *window, *sample)
	fmt.Print(xp.Table([]string{"offered rps", "λ (req/s)", "L (mean active streams)", "W client ms", "W handler ms",
		"λ·W client", "L / λ·W client", "λ·W handler", "L / λ·W handler", "samples", "requests"}, rows))
	fmt.Println()
	fmt.Println("The gauge brackets only the proxied part of a request: it is incremented after auth, rate limiting and the budget " +
		"reservation, and decremented before the settle. W(client) runs from send to `[DONE]` and so includes auth, limiter and " +
		"reservation but not the settle; W(handler) also includes the settle, which runs after the client has its `[DONE]`. A ratio " +
		"a few percent below 1 is therefore expected: it is the time spent outside the bracket.")
}

type result struct {
	lambda            float64
	l                 float64
	wClient, wHandler time.Duration
	samples, n        int
}

func measure(ctx context.Context, gw *xp.Gateway, key string, rate float64) (result, error) {
	hc := xp.Client()
	body := xp.Body(xp.Model, *maxToken)
	step := time.Duration(float64(time.Second) / rate)
	stop := make(chan struct{})
	var mu sync.Mutex
	var lat []time.Duration
	var winStart, winEnd time.Time
	var failed int
	var wg sync.WaitGroup

	start := time.Now()
	winStart = start.Add(*warmup)
	winEnd = winStart.Add(*window)
	// Arrivals continue past the window so the system stays loaded through it.
	go func() {
		for i := 0; ; i++ {
			at := start.Add(time.Duration(i) * step)
			select {
			case <-stop:
				return
			case <-time.After(time.Until(at)):
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := xp.Stream(ctx, hc, gw.ChatURL(), key, body)
				end := time.Now()
				mu.Lock()
				defer mu.Unlock()
				if !r.OK() {
					failed++
					return
				}
				if !end.Before(winStart) && end.Before(winEnd) {
					lat = append(lat, r.Total)
				}
			}()
		}
	}()

	time.Sleep(time.Until(winStart))
	sum0, cnt0, _, err := scrape(gw.URL)
	if err != nil {
		return result{}, err
	}
	var gauge float64
	samples := 0
	tick := time.NewTicker(*sample)
	for time.Now().Before(winEnd) {
		<-tick.C
		_, _, g, err := scrape(gw.URL)
		if err != nil {
			return result{}, err
		}
		gauge += g
		samples++
	}
	tick.Stop()
	sum1, cnt1, _, err := scrape(gw.URL)
	if err != nil {
		return result{}, err
	}
	close(stop)
	wg.Wait()
	if failed > 0 {
		return result{}, fmt.Errorf("%d requests failed", failed)
	}
	mu.Lock()
	defer mu.Unlock()
	return result{
		lambda:   float64(len(lat)) / window.Seconds(),
		l:        gauge / float64(samples),
		wClient:  xp.Mean(lat),
		wHandler: time.Duration((sum1 - sum0) / (cnt1 - cnt0) * float64(time.Second)),
		samples:  samples,
		n:        len(lat),
	}, nil
}

// scrape reads the stream-duration histogram sum and count and the active
// streams gauge from /metrics.
func scrape(base string) (sum, count, active float64, err error) {
	resp, err := http.Get(base + "/metrics")
	if err != nil {
		return 0, 0, 0, err
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<16), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		name, val, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		v, perr := strconv.ParseFloat(val, 64)
		if perr != nil {
			continue
		}
		switch name {
		case "gateway_stream_duration_seconds_sum":
			sum = v
		case "gateway_stream_duration_seconds_count":
			count = v
		case "gateway_active_streams":
			active = v
		}
	}
	return sum, count, active, sc.Err()
}
