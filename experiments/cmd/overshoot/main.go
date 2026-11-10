// Command overshoot measures how far a tenant's settled spend goes past its
// budget when many requests arrive at once, with budget reservation on and
// off (check-then-spend). Clients keep sending until they get a 402; the
// settled total is read from the Postgres ledger.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarang802/llm-gateway/experiments/internal/xp"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
)

// Pricing: body "Count for me." is 13 bytes → est_input 21 tokens; max_tokens 10.
//
//	reserve = ceil(21 × 1000 / 1000) + ceil(10 × 29000 / 1000) = 21 + 290 = 311 µ$
//	settle  = ceil(4 × 1000 / 1000) + 290 = 294 µ$  (the fake reports prompt_tokens = ceil(13/4) = 4)
const (
	priceIn   = 1000
	priceOut  = 29000
	maxTokens = 10
)

var (
	budgetMicro = flag.Int64("budget", 30_000, "tenant budget in micro-USD")
	concs       = flag.String("c", "1,10,50,200,500", "comma-separated concurrency levels")
	trials      = flag.Int("trials", 3, "trials per cell")
	latency     = flag.Duration("latency", 50*time.Millisecond, "fake provider time to first token")
	tps         = flag.Float64("tps", 100, "fake provider tokens per second")
)

type cell struct {
	admitted, rejected int
	settled            int64
}

func main() {
	flag.Parse()
	ctx := context.Background()
	fp := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Latency: *latency, TokensPerSec: *tps}))
	defer fp.Close()

	var rows [][]string
	worst := map[bool]int64{}
	for _, f := range strings.Split(*concs, ",") {
		c, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil {
			xp.Die("-c: %v", err)
		}
		for _, on := range []bool{true, false} {
			var sumSettled, maxSettled int64
			var sumAdmitted int
			for t := 0; t < *trials; t++ {
				r, err := run(ctx, fp.URL, c, on)
				if err != nil {
					xp.Die("c=%d reservation=%v: %v", c, on, err)
				}
				sumSettled += r.settled
				sumAdmitted += r.admitted
				maxSettled = max(maxSettled, r.settled)
			}
			mean := float64(sumSettled) / float64(*trials)
			over := max(mean-float64(*budgetMicro), 0)
			worstOver := max(maxSettled-*budgetMicro, 0)
			worst[on] = max(worst[on], worstOver)
			onOff := "off"
			if on {
				onOff = "on"
			}
			rows = append(rows, []string{
				fmt.Sprint(c), onOff,
				xp.F(float64(sumAdmitted)/float64(*trials), 1),
				xp.F(mean, 0), xp.F(over, 0), xp.F(100*over/float64(*budgetMicro), 1),
				fmt.Sprint(worstOver),
			})
		}
	}

	fmt.Println(xp.Header())
	fmt.Println()
	fmt.Printf("Budget %d µ$ per tenant. Each request reserves 311 µ$ and settles 294 µ$ (fake: %v to first token, %.0f tokens/s, %d tokens). "+
		"c clients each send requests back to back until their first 402; Σ settled is read from the ledger "+
		"(settled + expired rows) after every reservation closed. Mean of %d trials, fresh schema and tenant per trial.\n\n",
		*budgetMicro, *latency, *tps, maxTokens, *trials)
	fmt.Print(xp.Table([]string{"concurrency", "reservation", "admitted", "Σ settled µ$", "overshoot µ$", "overshoot %", "worst trial overshoot µ$"}, rows))
	fmt.Println()
	fmt.Printf("Worst overshoot across all trials: reservation on %d µ$, reservation off %d µ$.\n", worst[true], worst[false])
}

func run(ctx context.Context, upstreamURL string, conc int, reservationOn bool) (cell, error) {
	schema, err := xp.NewSchema(ctx)
	if err != nil {
		return cell{}, err
	}
	defer schema.Close()
	rdb, err := xp.Redis("")
	if err != nil {
		return cell{}, err
	}
	defer rdb.Close()
	tn, key, err := schema.Tenant(ctx, *budgetMicro, 1<<30)
	if err != nil {
		return cell{}, err
	}
	gw := xp.NewGateway(xp.GatewayConfig{
		Deployments: []xp.Dep{xp.Deployment("fake", upstreamURL, 1, priceIn, priceOut)},
		Store:       schema.Store,
		Budget:      budget.NewManager(schema.Store, rdb, 2*time.Minute, reservationOn),
	})
	defer gw.Close()

	hc := xp.Client()
	body := xp.Body(xp.Model, maxTokens)
	var admitted, rejected atomic.Int64
	var failed atomic.Int64
	var failMu sync.Mutex
	var firstFail string
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Open this worker's keep-alive connection before the start, so
			// the burst is not throttled by the listener's accept backlog.
			if resp, err := hc.Get(gw.URL + "/healthz"); err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			<-start
			for i := 0; i < 10_000; i++ {
				r := xp.Stream(ctx, hc, gw.ChatURL(), key, body)
				switch {
				case r.Status == 402:
					rejected.Add(1)
					return
				case r.OK():
					admitted.Add(1)
				default:
					failMu.Lock()
					if firstFail == "" {
						firstFail = fmt.Sprintf("status %d err %v errframe %v done %v", r.Status, r.Err, r.ErrFrame, r.Done)
					}
					failMu.Unlock()
					failed.Add(1)
					if failed.Load() > 100 {
						return
					}
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if f := failed.Load(); f > 0 {
		return cell{}, fmt.Errorf("%d requests failed with neither success nor 402; first: %s", f, firstFail)
	}
	if err := schema.WaitSettled(ctx, tn.ID, 30*time.Second); err != nil {
		return cell{}, err
	}
	settled, _, err := schema.Spend(ctx, tn.ID)
	if err != nil {
		return cell{}, err
	}
	return cell{admitted: int(admitted.Load()), rejected: int(rejected.Load()), settled: settled}, nil
}
