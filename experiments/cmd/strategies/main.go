// Command strategies compares the mid-stream failover strategies A–D: the
// primary deployment drops its connection after k tokens, a healthy fallback
// is available, and every client stream is checked against the fake
// provider's numbered tokens. Cost is what the real budget manager settled
// in Postgres.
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
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
)

const (
	priceIn  = 1000 // µ$ per 1k tokens
	priceOut = 4000
)

var (
	n         = flag.Int("n", 400, "requests per row")
	conc      = flag.Int("c", 20, "concurrent clients")
	maxTokens = flag.Int("max-tokens", 24, "max_tokens per request")
	latency   = flag.Duration("latency", 20*time.Millisecond, "fake provider time to first token")
	tps       = flag.Float64("tps", 200, "fake provider tokens per second")
)

type row struct {
	maxTokens int
	k         int // 0 = no fault
	strategy  proxy.Strategy
	overlap   int
	restart   bool
}

func (r row) fallback() string {
	switch {
	case r.restart:
		return "restates from tok0001"
	case r.overlap > 0:
		return fmt.Sprintf("repeats last %d tokens", r.overlap)
	}
	return "continues cleanly"
}

type stats struct {
	n, ok, garbled, dup, complete int
	ttft                          time.Duration
	cost                          float64 // mean settled µ$ per request
}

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
	if err := rdb.Ping(ctx).Err(); err != nil {
		xp.Die("redis: %v", err)
	}

	var rows []row
	for _, st := range []proxy.Strategy{proxy.StrategyA, proxy.StrategyB, proxy.StrategyC, proxy.StrategyD} {
		rows = append(rows, row{maxTokens: *maxTokens, strategy: st})
	}
	for _, k := range []int{2, 6, 12} {
		for _, st := range []proxy.Strategy{proxy.StrategyA, proxy.StrategyB, proxy.StrategyC, proxy.StrategyD} {
			rows = append(rows, row{maxTokens: *maxTokens, k: k, strategy: st})
		}
		rows = append(rows, row{maxTokens: *maxTokens, k: k, strategy: proxy.StrategyC, overlap: 2},
			row{maxTokens: *maxTokens, k: k, strategy: proxy.StrategyC, restart: true})
	}
	// Past the 200-byte splice bound: 30 tokens of 8 bytes were sent before the
	// drop, so a fallback that restates from the start cannot be matched.
	const longMax, longK = 64, 30
	nMain := len(rows)
	rows = append(rows,
		row{maxTokens: longMax, strategy: proxy.StrategyA},
		row{maxTokens: longMax, k: longK, strategy: proxy.StrategyC},
		row{maxTokens: longMax, k: longK, strategy: proxy.StrategyC, overlap: 2},
		row{maxTokens: longMax, k: longK, strategy: proxy.StrategyC, restart: true})

	results := make([]stats, len(rows))
	for i, r := range rows {
		s, err := run(ctx, schema, r)
		if err != nil {
			xp.Die("row %+v: %v", r, err)
		}
		results[i] = s
	}
	base := results[0] // strategy A, no fault

	fmt.Println(xp.Header())
	fmt.Println()
	fmt.Printf("Primary drops the connection after k content tokens (k = — is the no-fault baseline); the fallback is healthy. "+
		"Fake: %v to first token, %.0f tokens/s, max_tokens %d. Prices %d/%d µ$ per 1k tokens in/out on both deployments. "+
		"%d concurrent clients, %d requests per row. Extra TTFT (median) and extra cost (mean) are against strategy A with no fault (TTFT %s ms, cost %s µ$).\n\n",
		*latency, *tps, *maxTokens, priceIn, priceOut, *conc, *n, xp.Ms(base.ttft, 1), xp.F(base.cost, 1))
	head := []string{"k", "strategy", "fallback", "success %", "garbled %", "duplicated %", "complete %", "extra TTFT ms", "extra cost µ$", "n"}
	table := func(from, to int, base stats) string {
		var out [][]string
		for i := from; i < to; i++ {
			r, s := rows[i], results[i]
			k := "—"
			if r.k > 0 {
				k = fmt.Sprint(r.k)
			}
			out = append(out, []string{
				k, string(r.strategy), r.fallback(),
				xp.Pct(s.ok, s.n), xp.Pct(s.garbled, s.n), xp.Pct(s.dup, s.n), xp.Pct(s.complete, s.n),
				xp.Ms(s.ttft-base.ttft, 1), xp.F(s.cost-base.cost, 1), fmt.Sprint(s.n),
			})
		}
		return xp.Table(head, out)
	}
	fmt.Print(table(0, nMain, base))
	fmt.Println()
	fmt.Printf("Past the splice bound: max_tokens %d, drop after k = %d tokens (%d bytes already sent, above the 200-byte bound). "+
		"Baseline is strategy A with no fault at max_tokens %d.\n\n", longMax, longK, 8*longK, longMax)
	fmt.Print(table(nMain, len(rows), results[nMain]))
	fmt.Println()
	fmt.Println("success: the stream ended with `[DONE]` and no error frame. garbled: the client text is not exactly " +
		"`tok0001 … tokNNNN` for some N (a gap, repeat or fragment). duplicated: a token number appears twice. " +
		"complete: all max_tokens tokens arrived in order. TTFT is the median time to the first content token over " +
		"requests that received one. Cost is the mean settled micro-USD per request from the ledger, including attempts " +
		"that failed (a dropped attempt has no usage chunk, so it is charged its input estimate plus the byte length of " +
		"the text it produced).")
}

func run(ctx context.Context, schema *xp.Schema, r row) (stats, error) {
	rdb, err := xp.Redis("")
	if err != nil {
		return stats{}, err
	}
	defer rdb.Close()
	tn, key, err := schema.Tenant(ctx, 1<<40, 1<<30)
	if err != nil {
		return stats{}, err
	}
	fa := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Latency: *latency, TokensPerSec: *tps, DropAfterK: r.k, Seed: 1}))
	defer fa.Close()
	fb := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Latency: *latency, TokensPerSec: *tps, Seed: 2,
		ContinueOverlap: r.overlap, RestartNumbering: r.restart}))
	defer fb.Close()
	gw := xp.NewGateway(xp.GatewayConfig{
		Deployments: []xp.Dep{
			xp.Deployment("primary", fa.URL, 1_000_000, priceIn, priceOut),
			xp.Deployment("fallback", fb.URL, 1, priceIn, priceOut),
		},
		Strategy: r.strategy,
		// Wide enough that every request may fail over once: this experiment
		// measures the strategies, the fallback experiment the retry budget.
		Retry: retry.NewBudget(1, 1000, 10*time.Second, nil),
		// Never opens on drops, so every request meets the fault.
		Breaker: breaker.Config{FailureRatio: 2, MinRequests: 1 << 30},
		Store:   schema.Store,
		Budget:  budget.NewManager(schema.Store, rdb, 2*time.Minute, true),
	})
	defer gw.Close()

	hc := xp.Client()
	body := xp.Body(xp.Model, r.maxTokens)
	res := make([]xp.Result, *n)
	var wg sync.WaitGroup
	next := make(chan int)
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				res[i] = xp.Stream(ctx, hc, gw.ChatURL(), key, body)
			}
		}()
	}
	for i := range res {
		next <- i
	}
	close(next)
	wg.Wait()

	if err := schema.WaitSettled(ctx, tn.ID, 30*time.Second); err != nil {
		return stats{}, err
	}
	spent, _, err := schema.Spend(ctx, tn.ID)
	if err != nil {
		return stats{}, err
	}
	s := stats{n: len(res), cost: float64(spent) / float64(len(res))}
	var ttfts []time.Duration
	for _, x := range res {
		if x.OK() {
			s.ok++
		}
		g, d, c := xp.Seq(x.Text)
		if g {
			s.garbled++
		}
		if d {
			s.dup++
		}
		if !g && c == r.maxTokens && x.OK() {
			s.complete++
		}
		if x.TTFT > 0 {
			ttfts = append(ttfts, x.TTFT)
		}
	}
	s.ttft = xp.Percentile(ttfts, 50)
	return s, nil
}
