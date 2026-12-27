//go:build integration

package limiter_test

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/limiter"
	"github.com/tarang802/llm-gateway/internal/testenv"
)

func TestBurst(t *testing.T) {
	l := limiter.New(testenv.Redis(t), limiter.FailClosed, 1)
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		d, err := l.Allow(ctx, "burst", 60, 10)
		if err != nil || !d.Allowed || d.Degraded {
			t.Fatalf("call %d: %+v %v, want allowed", i, d, err)
		}
	}
	d, err := l.Allow(ctx, "burst", 60, 10)
	if err != nil || d.Allowed {
		t.Fatalf("11th call: %+v %v, want denied", d, err)
	}
	if d.RetryAfter <= 0 || d.RetryAfter > time.Second+50*time.Millisecond {
		t.Fatalf("RetryAfter = %v, want (0, ~1s] at 60 rpm", d.RetryAfter)
	}
}

func TestBurstDefaultsToRPM(t *testing.T) {
	l := limiter.New(testenv.Redis(t), limiter.FailClosed, 1)
	n := 0
	for {
		d, err := l.Allow(context.Background(), "def", 7, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !d.Allowed {
			break
		}
		n++
		if n > 20 {
			t.Fatal("unbounded")
		}
	}
	if n != 7 {
		t.Fatalf("admitted %d with burst<=0, want rpm=7", n)
	}
}

func TestRefill(t *testing.T) {
	l := limiter.New(testenv.Redis(t), limiter.FailClosed, 1)
	ctx := context.Background()
	// rpm 600 = one token per 100ms.
	for i := 0; i < 5; i++ {
		if d, err := l.Allow(ctx, "refill", 600, 5); err != nil || !d.Allowed {
			t.Fatalf("drain %d: %+v %v", i, d, err)
		}
	}
	if d, _ := l.Allow(ctx, "refill", 600, 5); d.Allowed {
		t.Fatal("bucket should be empty")
	}
	time.Sleep(130 * time.Millisecond)
	if d, err := l.Allow(ctx, "refill", 600, 5); err != nil || !d.Allowed {
		t.Fatalf("after 130ms: %+v %v, want allowed", d, err)
	}
	if d, _ := l.Allow(ctx, "refill", 600, 5); d.Allowed {
		t.Fatal("only one token should have refilled")
	}
}

// TestConcurrentAdmissions checks that racing calls admit exactly the burst.
// The workers' connections are opened first, so that dialing does not eat
// into the limiter's 200 ms on a busy machine.
func TestConcurrentAdmissions(t *testing.T) {
	const workers, calls = 16, 1000
	rdb := testenv.Redis(t)
	l := limiter.New(rdb, limiter.FailClosed, 1)
	ctx := context.Background()
	var conns []*redis.Conn
	for i := 0; i < workers; i++ {
		c := rdb.Conn()
		if err := c.Ping(ctx).Err(); err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.Close() // back to the pool
	}
	var next atomic.Int64
	var allowed atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next.Add(1) <= calls {
				d, err := l.Allow(ctx, "conc", 60, 50)
				if err != nil {
					t.Error(err)
					return
				}
				if d.Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	// rpm 60 refills one token per second, so a run that takes longer than
	// a second is allowed one extra admission per elapsed second.
	want := int64(50 + int(time.Since(start).Seconds()))
	if got := allowed.Load(); got != want {
		t.Fatalf("admitted %d, want exactly %d", got, want)
	}
}

// oracle is an exact token bucket in float seconds.
type oracle struct {
	rate, cap, tokens float64
	last              float64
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

func TestAgainstOracle(t *testing.T) {
	const rpm, burst = 300, 5 // 5 tokens per second
	l := limiter.New(testenv.Redis(t), limiter.FailClosed, 1)
	ctx := context.Background()

	// Schedule (offsets in ms): bursts, steady trickle and gaps over ~5.5s.
	var offsets []int
	add := func(from, n, step int) {
		for i := 0; i < n; i++ {
			offsets = append(offsets, from+i*step)
		}
	}
	add(0, 12, 5)      // burst of 12
	add(1000, 8, 5)    // another burst after 1s
	add(1500, 40, 50)  // steady 20/s for 2s (above the 5/s limit)
	add(3800, 6, 5)    // burst after a gap
	add(4500, 10, 100) // 10/s for 1s

	start := time.Now()
	var stamps []float64
	admitted := 0
	for _, off := range offsets {
		time.Sleep(time.Until(start.Add(time.Duration(off) * time.Millisecond)))
		before := time.Now()
		d, err := l.Allow(ctx, "oracle", rpm, burst)
		after := time.Now()
		if err != nil {
			t.Fatal(err)
		}
		if d.Allowed {
			admitted++
		}
		// The script runs somewhere between send and receive; use the midpoint.
		mid := before.Add(after.Sub(before) / 2)
		stamps = append(stamps, mid.Sub(start).Seconds())
	}
	o := &oracle{rate: float64(rpm) / 60, cap: burst, tokens: burst}
	want := 0
	for _, s := range stamps {
		if o.allow(s) {
			want++
		}
	}
	diff := admitted - want
	t.Logf("calls=%d admitted=%d oracle=%d diff=%d", len(stamps), admitted, want, diff)
	if diff < -1 || diff > 1 {
		t.Fatalf("admitted %d vs oracle %d: off by %d, want |diff| <= 1", admitted, want, diff)
	}
}

// toxiClient reaches the same Redis through the toxiproxy listener.
func toxiClient(t *testing.T) *redis.Client {
	t.Helper()
	_ = testenv.Redis(t) // validates env and flushes
	return testenv.RedisVia(t, testenv.ToxiproxyRedisAddr(t))
}

func TestRedisDownModes(t *testing.T) {
	toxi := testenv.Toxiproxy(t)
	ctx := context.Background()
	rdb := toxiClient(t)

	open := limiter.New(rdb, limiter.FailOpen, 2)
	closed := limiter.New(rdb, limiter.FailClosed, 2)
	local := limiter.New(rdb, limiter.LocalFraction, 2)

	// Healthy: normal limiting, not degraded.
	for _, l := range []*limiter.Limiter{open, closed, local} {
		if d, err := l.Allow(ctx, "healthy", 60, 3); err != nil || !d.Allowed || d.Degraded {
			t.Fatalf("healthy: %+v %v", d, err)
		}
	}

	toxi.Disable("redis")

	// FailOpen admits everything, flagged degraded.
	for i := 0; i < 10; i++ {
		d, err := open.Allow(ctx, "down", 60, 3)
		if err != nil || !d.Allowed || !d.Degraded {
			t.Fatalf("fail_open call %d: %+v %v", i, d, err)
		}
	}
	// FailClosed rejects with ErrUnavailable.
	t0 := time.Now()
	if _, err := closed.Allow(ctx, "down", 60, 3); !errors.Is(err, limiter.ErrUnavailable) {
		t.Fatalf("fail_closed err = %v, want ErrUnavailable", err)
	}
	if el := time.Since(t0); el > time.Second {
		t.Fatalf("outage detected after %v, want well under 1s", el)
	}

	// LocalFraction with 2 instances: admissions <= ceil(burst/2) + elapsed*rate/2.
	const rpm, burst = 600, 10 // 10/s, local share 5/s, capacity 5
	var admitted int
	lfStart := time.Now()
	for time.Since(lfStart) < 1500*time.Millisecond {
		d, err := local.Allow(ctx, "lf", rpm, burst)
		if err != nil {
			t.Fatalf("local_fraction err: %v", err)
		}
		if !d.Degraded {
			t.Fatal("local_fraction decision not flagged degraded")
		}
		if d.Allowed {
			admitted++
		}
	}
	elapsed := time.Since(lfStart).Seconds()
	bound := math.Ceil(float64(burst)/2) + elapsed*float64(rpm)/60/2
	t.Logf("local_fraction: admitted=%d bound=%.2f elapsed=%.2fs", admitted, bound, elapsed)
	if float64(admitted) > bound {
		t.Fatalf("local_fraction admitted %d > bound %.2f", admitted, bound)
	}
	if admitted < 5 {
		t.Fatalf("local_fraction admitted only %d, expected at least the local burst of 5", admitted)
	}

	// Recovery: normal Redis limiting resumes, no longer degraded.
	toxi.Enable("redis")
	var d limiter.Decision
	var err error
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		d, err = closed.Allow(ctx, "recovered", 60, 2)
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || !d.Allowed || d.Degraded {
		t.Fatalf("after Enable: %+v %v, want normal allowed", d, err)
	}
	if d, _ := closed.Allow(ctx, "recovered", 60, 2); !d.Allowed {
		t.Fatal("second token should be available")
	}
	if d, err := closed.Allow(ctx, "recovered", 60, 2); err != nil || d.Allowed {
		t.Fatalf("third call: %+v %v, want denied by real limiting", d, err)
	}
	// local_fraction notices once its cooldown runs out (1s).
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if d, err = local.Allow(ctx, "recovered2", 60, 2); err == nil && !d.Degraded {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || d.Degraded {
		t.Fatalf("local_fraction after recovery: %+v %v, want non-degraded", d, err)
	}
}

func TestCallerCancelNotOutage(t *testing.T) {
	l := limiter.New(testenv.Redis(t), limiter.FailOpen, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d, err := l.Allow(ctx, "cancel", 60, 5)
	if !errors.Is(err, context.Canceled) || d.Allowed {
		t.Fatalf("got %+v, %v; want context.Canceled and not allowed", d, err)
	}
}

// A Redis that accepts the connection but never answers must still be
// detected within the limiter's own timeout, not the client's 3 s read
// timeout.
func TestHungRedisDecidesFast(t *testing.T) {
	toxi := testenv.Toxiproxy(t)
	ctx := context.Background()
	rdb := toxiClient(t)
	closed := limiter.New(rdb, limiter.FailClosed, 1)
	open := limiter.New(rdb, limiter.FailOpen, 1)
	if d, err := closed.Allow(ctx, "hung", 60, 3); err != nil || !d.Allowed {
		t.Fatalf("healthy: %+v %v", d, err) // also warms an established connection
	}

	toxi.AddToxic("redis", "hang", "timeout", map[string]any{"timeout": 0})

	t0 := time.Now()
	if _, err := closed.Allow(ctx, "hung", 60, 3); !errors.Is(err, limiter.ErrUnavailable) {
		t.Fatalf("fail_closed err = %v, want ErrUnavailable", err)
	}
	if el := time.Since(t0); el > 400*time.Millisecond {
		t.Fatalf("fail_closed decided after %v, want about 200ms", el)
	}
	t0 = time.Now()
	if d, err := open.Allow(ctx, "hung", 60, 3); err != nil || !d.Degraded {
		t.Fatalf("fail_open: %+v %v", d, err)
	}
	if el := time.Since(t0); el > 400*time.Millisecond {
		t.Fatalf("fail_open decided after %v, want about 200ms", el)
	}
}
