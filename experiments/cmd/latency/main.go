// Command latency measures the latency the gateway adds over calling the
// fake provider directly. It drives running binaries over loopback HTTP
// (cmd/fakeprovider and cmd/gateway, started by run.sh) with closed-loop
// virtual users, one target at a time, and also an in-process proxy-only
// gateway (no auth, limiter or budget) in front of the same fake provider to
// separate the streaming path from the Redis and Postgres work.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/experiments/internal/xp"
)

var (
	fakeURL   = flag.String("fake", "http://127.0.0.1:9100", "fake provider base URL")
	gwURL     = flag.String("gateway", "http://127.0.0.1:8080", "gateway base URL")
	key       = flag.String("key", os.Getenv("GATEWAY_KEY"), "gateway API key (default $GATEWAY_KEY)")
	vus       = flag.Int("vus", 50, "concurrent virtual users")
	duration  = flag.Duration("duration", 60*time.Second, "run length per target")
	maxTokens = flag.Int("max-tokens", 20, "max_tokens per request")
)

type stats struct {
	ttft, total []time.Duration
	failed      int
}

func main() {
	flag.Parse()
	if *key == "" {
		xp.Die("-key or GATEWAY_KEY is required")
	}
	ctx := context.Background()
	direct := drive(ctx, *fakeURL+"/v1/chat/completions", "")
	proxyOnly := xp.NewGateway(xp.GatewayConfig{Deployments: []xp.Dep{xp.Deployment("fake", *fakeURL, 1, 150, 600)}})
	po := drive(ctx, proxyOnly.ChatURL(), "x")
	proxyOnly.Close()
	full := drive(ctx, *gwURL+"/v1/chat/completions", *key)

	row := func(name string, s stats) []string {
		return []string{name, fmt.Sprint(len(s.ttft)), fmt.Sprint(s.failed),
			xp.Ms(xp.Percentile(s.ttft, 50), 2), xp.Ms(xp.Percentile(s.ttft, 95), 2), xp.Ms(xp.Percentile(s.ttft, 99), 2),
			xp.Ms(xp.Percentile(s.total, 50), 2), xp.Ms(xp.Percentile(s.total, 95), 2), xp.Ms(xp.Percentile(s.total, 99), 2)}
	}
	added := func(name string, s stats) []string {
		d := func(xs, bs []time.Duration, p float64) string {
			return fmt.Sprintf("%+.2f", float64(xp.Percentile(xs, p)-xp.Percentile(bs, p))/float64(time.Millisecond))
		}
		return []string{name, "", "", d(s.ttft, direct.ttft, 50), d(s.ttft, direct.ttft, 95), d(s.ttft, direct.ttft, 99),
			d(s.total, direct.total, 50), d(s.total, direct.total, 95), d(s.total, direct.total, 99)}
	}

	fmt.Println(xp.Header())
	fmt.Println()
	fmt.Printf("Go load driver on the same host over loopback. %d closed-loop virtual users per target for %v, targets run one after "+
		"another. Each request streams %d tokens from the fake provider; TTFT is send to the first content byte, total is send to `[DONE]`. "+
		"`gateway (full)` is the cmd/gateway binary: API-key auth (cached), Redis rate limiter, budget reservation in Postgres + Redis "+
		"before the upstream call. `gateway (proxy only)` is the same proxy, router and SSE path in process with auth, limiter and "+
		"budget left out.\n\n", *vus, *duration, *maxTokens)
	head := []string{"target", "requests", "failed", "TTFT p50 ms", "TTFT p95 ms", "TTFT p99 ms", "total p50 ms", "total p95 ms", "total p99 ms"}
	fmt.Print(xp.Table(head, [][]string{
		row("fake provider (direct)", direct),
		row("gateway (proxy only)", po),
		row("gateway (full)", full),
		added("added by proxy only", po),
		added("added by full gateway", full),
	}))
}

func drive(ctx context.Context, url, key string) stats {
	hc := xp.Client()
	body := xp.Body(xp.Model, *maxTokens)
	var mu sync.Mutex
	var s stats
	// Warm up connections and caches for two seconds before measuring.
	for _, measure := range []bool{false, true} {
		d := 2 * time.Second
		if measure {
			d = *duration
		}
		end := time.Now().Add(d)
		var wg sync.WaitGroup
		for v := 0; v < *vus; v++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(end) {
					r := xp.Stream(ctx, hc, url, key, body)
					if !measure {
						continue
					}
					mu.Lock()
					if r.OK() {
						s.ttft = append(s.ttft, r.TTFT)
						s.total = append(s.total, r.Total)
					} else {
						s.failed++
					}
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
	}
	return s
}
