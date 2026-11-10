// Command limiter compares the Redis token-bucket limiter, through each
// Redis-down mode, against an exact in-process token bucket (the oracle) fed
// the same decision timestamps. Redis is reached through Toxiproxy, which
// cuts it for the middle of the run.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/experiments/internal/xp"
	"github.com/tarang802/llm-gateway/internal/limiter"
)

var (
	rpm      = flag.Int("rpm", 600, "tenant limit, requests per minute")
	burst    = flag.Int("burst", 20, "bucket capacity")
	rate     = flag.Float64("rate", 25, "offered requests per second, all instances together")
	upFor    = flag.Duration("up", 3*time.Second, "Redis up before the outage")
	downFor  = flag.Duration("down", 5*time.Second, "outage length")
	after    = flag.Duration("after", 3*time.Second, "Redis up after the outage")
	toxiURL  = flag.String("toxiproxy", xp.Env("TOXIPROXY_URL", "http://127.0.0.1:8474"), "Toxiproxy API")
	toxiAddr = flag.String("redis-via", xp.Env("TOXIPROXY_REDIS_ADDR", "127.0.0.1:26379"), "Redis through Toxiproxy")
)

type scenario struct {
	name      string
	mode      limiter.Mode
	modeName  string
	outage    bool
	instances int
	share     []float64 // fraction of traffic per instance
}

type decision struct {
	at       float64 // seconds since start, midpoint of the call
	allowed  bool
	degraded bool
	unavail  bool
	phase    int // 0 before the outage, 1 during, 2 after
	instance int
}

func main() {
	flag.Parse()
	ctx := context.Background()
	scenarios := []scenario{
		{"Redis up throughout", limiter.FailClosed, "fail_closed", false, 1, []float64{1}},
		{"fail_open", limiter.FailOpen, "fail_open", true, 1, []float64{1}},
		{"fail_closed", limiter.FailClosed, "fail_closed", true, 1, []float64{1}},
		{"local_fraction, 2 instances, even 50/50", limiter.LocalFraction, "local_fraction", true, 2, []float64{.5, .5}},
		{"local_fraction, 2 instances, uneven 80/20", limiter.LocalFraction, "local_fraction", true, 2, []float64{.8, .2}},
	}
	var rows [][]string
	for _, sc := range scenarios {
		ds, err := run(ctx, sc)
		if err != nil {
			xp.Die("%s: %v", sc.name, err)
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i].at < ds[j].at })
		o := oracle{rate: float64(*rpm) / 60, cap: float64(*burst), tokens: float64(*burst)}
		var admitted, want, unavail int
		var delta [3]int // admitted − oracle per phase
		for _, d := range ds {
			ok := o.allow(d.at)
			if ok {
				want++
				delta[d.phase]--
			}
			if d.allowed {
				admitted++
				delta[d.phase]++
			}
			if d.unavail {
				unavail++
			}
		}
		over := admitted - want
		slack, within := slackFor(sc, delta[1], over)
		outage, recovery := "—", "—"
		if sc.outage {
			outage, recovery = fmt.Sprintf("%+d", delta[1]), fmt.Sprintf("%+d", delta[2])
		}
		rows = append(rows, []string{
			sc.name, fmt.Sprint(len(ds)), fmt.Sprint(admitted), fmt.Sprint(want),
			fmt.Sprintf("%+.1f", 100*float64(over)/float64(want)),
			outage, recovery, fmt.Sprint(unavail), slack, within,
		})
	}

	fmt.Println(xp.Header())
	fmt.Println()
	fmt.Printf("One tenant, limit %d rpm (%.0f/s), burst %d. Offered load %.0f requests/s for %v: Redis up %v, cut through Toxiproxy for %v, up again for %v. "+
		"Each request is an independent goroutine fired on schedule; with more than one instance, requests are dealt to separate Limiter "+
		"objects (one per simulated gateway instance, GATEWAY_INSTANCES = 2) in the given proportion. The oracle is one exact token bucket "+
		"fed every decision's timestamp (midpoint of the call), as if a single perfect limiter had seen all traffic.\n\n",
		*rpm, float64(*rpm)/60, *burst, *rate, *upFor+*downFor+*after, *upFor, *downFor, *after)
	fmt.Print(xp.Table([]string{"scenario", "requests", "admitted", "oracle", "error %", "Δ during outage", "Δ after recovery", "503 (unavailable)", "documented slack (outage)", "within slack (outage window)"}, rows))
	fmt.Println()
	fmt.Println("error % is (admitted − oracle) / oracle over the whole run; Δ is admitted − oracle among the decisions made during " +
		"the outage and after Redis came back. Documented slack (design §3): fail_open is unbounded while Redis is down; fail_closed " +
		"admits nothing extra (it rejects instead, counted as 503); local_fraction admits at most one local burst ⌈burst / instances⌉ " +
		"per instance beyond the oracle, so the bound here is instances × ⌈burst / instances⌉. The Δ after recovery is not covered " +
		"by the documented slack: decisions made without Redis do not consume the Redis bucket, so it refills during the outage and " +
		"admits up to one more full burst when Redis returns, whatever the mode.")
}

func slackFor(sc scenario, outage, over int) (string, string) {
	yes := func(b bool) string {
		if b {
			return "yes"
		}
		return "**no**"
	}
	switch {
	case !sc.outage:
		return "±1 (timing)", yes(over >= -1 && over <= 1)
	case sc.mode == limiter.FailOpen:
		return "unbounded", "n/a"
	case sc.mode == limiter.FailClosed:
		return "0", yes(outage <= 0)
	}
	bound := sc.instances * int(math.Ceil(float64(*burst)/float64(sc.instances)))
	return fmt.Sprintf("≤ +%d", bound), yes(outage <= bound)
}

// oracle is an exact token bucket in float seconds.
type oracle struct {
	rate, cap, tokens, last float64
}

func (o *oracle) allow(at float64) bool {
	o.tokens = math.Min(o.cap, o.tokens+(at-o.last)*o.rate)
	o.last = at
	if o.tokens >= 1 {
		o.tokens--
		return true
	}
	return false
}

func toxi(enabled bool) error {
	body := fmt.Sprintf(`{"enabled":%t}`, enabled)
	resp, err := http.Post(strings.TrimRight(*toxiURL, "/")+"/proxies/redis", "application/json", strings.NewReader(body))
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("toxiproxy: status %d", resp.StatusCode)
	}
	return nil
}

func run(ctx context.Context, sc scenario) ([]decision, error) {
	if err := toxi(true); err != nil {
		return nil, fmt.Errorf("toxiproxy at %s: %w", *toxiURL, err)
	}
	defer func() { _ = toxi(true) }()
	tenant := "lim-" + xp.RandHex(4)
	var lims []*limiter.Limiter
	for i := 0; i < sc.instances; i++ {
		rdb, err := xp.Redis(*toxiAddr)
		if err != nil {
			return nil, err
		}
		defer rdb.Close()
		if err := rdb.Ping(ctx).Err(); err != nil {
			return nil, fmt.Errorf("redis via toxiproxy: %w", err)
		}
		lims = append(lims, limiter.New(rdb, sc.mode, sc.instances))
	}

	total := *upFor + *downFor + *after
	n := int(total.Seconds() * *rate)
	step := time.Duration(float64(time.Second) / *rate)
	var (
		mu  sync.Mutex
		ds  []decision
		wg  sync.WaitGroup
		out struct {
			sync.Mutex
			phase int
			err   error
		}
	)
	start := time.Now()
	if sc.outage {
		go func() {
			time.Sleep(*upFor)
			out.Lock()
			if err := toxi(false); err != nil && out.err == nil {
				out.err = fmt.Errorf("cut redis: %w", err)
			}
			out.phase = 1
			out.Unlock()
			time.Sleep(*downFor)
			out.Lock()
			if err := toxi(true); err != nil && out.err == nil {
				out.err = fmt.Errorf("restore redis: %w", err)
			}
			out.phase = 2
			out.Unlock()
		}()
	}
	// Deal requests to instances deterministically in proportion to share.
	acc := make([]float64, sc.instances)
	for i := 0; i < n; i++ {
		inst := 0
		for j := range acc {
			acc[j] += sc.share[j]
		}
		for j := range acc {
			if acc[j] > acc[inst] {
				inst = j
			}
		}
		acc[inst]--
		time.Sleep(time.Until(start.Add(time.Duration(i) * step)))
		out.Lock()
		phase := out.phase
		out.Unlock()
		wg.Add(1)
		go func(l *limiter.Limiter, inst int, phase int) {
			defer wg.Done()
			before := time.Now()
			d, err := l.Allow(ctx, tenant, *rpm, *burst)
			after := time.Now()
			mid := before.Add(after.Sub(before) / 2).Sub(start).Seconds()
			x := decision{at: mid, instance: inst, phase: phase}
			switch {
			case errors.Is(err, limiter.ErrUnavailable):
				x.unavail = true
			case err != nil:
				x.unavail = true
			default:
				x.allowed, x.degraded = d.Allowed, d.Degraded
			}
			mu.Lock()
			ds = append(ds, x)
			mu.Unlock()
		}(lims[inst], inst, phase)
	}
	wg.Wait()
	// Let the outage goroutine finish before the next scenario.
	time.Sleep(time.Until(start.Add(*upFor + *downFor + 100*time.Millisecond)))
	out.Lock()
	defer out.Unlock()
	if out.err != nil {
		return nil, fmt.Errorf("toxiproxy at %s: %w", *toxiURL, out.err)
	}
	return ds, nil
}
