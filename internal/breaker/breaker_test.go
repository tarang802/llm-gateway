package breaker

import (
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newTest(cfg Config) (*Breaker, *fakeClock) {
	c := newClock()
	return New(cfg, c.Now), c
}

func do(t *testing.T, b *Breaker, o Outcome, ra time.Duration) {
	t.Helper()
	rep, ok := b.Allow()
	if !ok {
		t.Fatalf("Allow refused in state %s", b.State())
	}
	rep(o, ra)
}

func trip(t *testing.T, b *Breaker) {
	t.Helper()
	for i := 0; i < 5 && b.State() == Closed; i++ {
		do(t, b, Failure, 0)
	}
	if b.State() != Open {
		t.Fatalf("expected open, got %s", b.State())
	}
}

func TestStateString(t *testing.T) {
	if Closed.String() != "closed" || Open.String() != "open" || HalfOpen.String() != "half_open" {
		t.Fatal("bad state strings")
	}
}

func TestOpensOnFailureRatio(t *testing.T) {
	b, _ := newTest(Config{})
	for i := 0; i < 4; i++ {
		do(t, b, Failure, 0)
	}
	if b.State() != Closed {
		t.Fatal("must stay closed below MinRequests")
	}
	do(t, b, Success, 0) // 5 requests, 4/5 failures
	if b.State() != Open {
		t.Fatalf("want open, got %s", b.State())
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("open breaker must refuse")
	}
}

func TestStaysClosedBelowRatio(t *testing.T) {
	b, _ := newTest(Config{})
	for i := 0; i < 6; i++ {
		do(t, b, Success, 0)
	}
	for i := 0; i < 2; i++ {
		do(t, b, Failure, 0)
	}
	if b.State() != Closed {
		t.Fatalf("2/8 should stay closed, got %s", b.State())
	}
}

func TestWindowRolls(t *testing.T) {
	b, c := newTest(Config{})
	for i := 0; i < 4; i++ {
		do(t, b, Failure, 0)
	}
	c.Advance(11 * time.Second)
	do(t, b, Failure, 0)
	if b.State() != Closed {
		t.Fatal("old failures must have rolled out")
	}
	if s := b.Snapshot(); s.Requests != 1 {
		t.Fatalf("requests=%d", s.Requests)
	}
}

func TestOpensImmediatelyOn429(t *testing.T) {
	b, c := newTest(Config{})
	do(t, b, RateLimited, 0)
	if b.State() != Open {
		t.Fatalf("want open, got %s", b.State())
	}
	if got := b.Snapshot().OpenUntil.Sub(c.Now()); got != 10*time.Second {
		t.Fatalf("cooldown=%v", got)
	}
}

func TestRetryAfterSetsCooldown(t *testing.T) {
	b, c := newTest(Config{})
	do(t, b, RateLimited, 30*time.Second)
	if got := b.Snapshot().OpenUntil.Sub(c.Now()); got != 30*time.Second {
		t.Fatalf("cooldown=%v", got)
	}
	c.Advance(29 * time.Second)
	if b.State() != Open {
		t.Fatal("still open")
	}
	c.Advance(time.Second)
	if b.State() != HalfOpen {
		t.Fatal("want half-open")
	}
}

func TestRetryAfterCapped(t *testing.T) {
	b, c := newTest(Config{})
	do(t, b, RateLimited, time.Hour)
	if got := b.Snapshot().OpenUntil.Sub(c.Now()); got != 2*time.Minute {
		t.Fatalf("cooldown=%v", got)
	}
}

func TestHalfOpenAfterCooldown(t *testing.T) {
	b, c := newTest(Config{})
	trip(t, b)
	c.Advance(9 * time.Second)
	if b.State() != Open {
		t.Fatal("want open")
	}
	c.Advance(time.Second)
	if b.State() != HalfOpen {
		t.Fatal("want half-open")
	}
	if s := b.Snapshot(); s.State != "half_open" || !s.OpenUntil.IsZero() {
		t.Fatalf("%+v", s)
	}
}

func TestHalfOpenLimitsProbes(t *testing.T) {
	b, c := newTest(Config{})
	trip(t, b)
	c.Advance(10 * time.Second)
	for i := 0; i < 3; i++ {
		if _, ok := b.Allow(); !ok {
			t.Fatalf("probe %d refused", i)
		}
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("4th concurrent probe must be refused")
	}
}

func TestProbesSucceedClose(t *testing.T) {
	b, c := newTest(Config{})
	trip(t, b)
	c.Advance(10 * time.Second)
	var reps []func(Outcome, time.Duration)
	for i := 0; i < 3; i++ {
		r, ok := b.Allow()
		if !ok {
			t.Fatal("refused")
		}
		reps = append(reps, r)
	}
	reps[0](Success, 0)
	reps[1](Success, 0)
	if b.State() != HalfOpen {
		t.Fatal("must wait for all probes")
	}
	reps[2](Success, 0)
	if b.State() != Closed {
		t.Fatalf("want closed, got %s", b.State())
	}
	s := b.Snapshot()
	if s.Requests != 0 || !s.OpenUntil.IsZero() {
		t.Fatalf("window not cleared: %+v", s)
	}
	trip(t, b)
	if got := b.Snapshot().OpenUntil.Sub(c.Now()); got != 10*time.Second {
		t.Fatalf("cooldown=%v", got)
	}
}

func TestProbeFailureDoublesCooldown(t *testing.T) {
	b, c := newTest(Config{})
	trip(t, b)
	want := []time.Duration{20 * time.Second, 40 * time.Second, 80 * time.Second, 120 * time.Second, 120 * time.Second}
	prev := 10 * time.Second
	for _, w := range want {
		c.Advance(prev)
		if b.State() != HalfOpen {
			t.Fatalf("want half-open after %v", prev)
		}
		do(t, b, Failure, 0)
		if b.State() != Open {
			t.Fatal("want open")
		}
		if got := b.Snapshot().OpenUntil.Sub(c.Now()); got != w {
			t.Fatalf("cooldown=%v want %v", got, w)
		}
		prev = w
	}
}

func TestProbeRateLimitedUsesRetryAfter(t *testing.T) {
	b, c := newTest(Config{})
	trip(t, b)
	c.Advance(10 * time.Second)
	do(t, b, RateLimited, 45*time.Second) // doubled is 20s, retryAfter 45s wins
	if got := b.Snapshot().OpenUntil.Sub(c.Now()); got != 45*time.Second {
		t.Fatalf("cooldown=%v", got)
	}
	c.Advance(45 * time.Second)
	do(t, b, RateLimited, time.Second) // doubled 90s wins
	if got := b.Snapshot().OpenUntil.Sub(c.Now()); got != 90*time.Second {
		t.Fatalf("cooldown=%v", got)
	}
}

func TestIgnoreDoesNotCount(t *testing.T) {
	b, c := newTest(Config{})
	for i := 0; i < 10; i++ {
		do(t, b, Ignore, 0)
	}
	if s := b.Snapshot(); s.Requests != 0 || b.State() != Closed {
		t.Fatalf("%+v", s)
	}
	trip(t, b)
	c.Advance(10 * time.Second)
	for i := 0; i < 3; i++ {
		do(t, b, Ignore, 0) // slot released each time
	}
	if _, ok := b.Allow(); !ok {
		t.Fatal("ignored probes must release slots")
	}
	if b.State() != HalfOpen {
		t.Fatal("ignore must not close")
	}
}

func TestIgnoredSlotReusedCumulativeSuccess(t *testing.T) {
	b, c := newTest(Config{})
	trip(t, b)
	c.Advance(10 * time.Second)
	do(t, b, Success, 0)
	do(t, b, Ignore, 0)
	do(t, b, Success, 0)
	if b.State() != HalfOpen {
		t.Fatal("2 successes only")
	}
	do(t, b, Success, 0)
	if b.State() != Closed {
		t.Fatalf("want closed, got %s", b.State())
	}
}

func TestStaleReportIgnored(t *testing.T) {
	b, c := newTest(Config{})
	slow, ok := b.Allow() // admitted while closed
	if !ok {
		t.Fatal("refused")
	}
	trip(t, b)
	c.Advance(10 * time.Second)
	probe, _ := b.Allow()
	slow(Failure, 0) // stale: must not reopen
	if b.State() != HalfOpen {
		t.Fatalf("stale report changed state to %s", b.State())
	}
	probe(Success, 0)
	do(t, b, Success, 0)
	do(t, b, Success, 0)
	if b.State() != Closed {
		t.Fatalf("want closed, got %s", b.State())
	}
}

func TestStaleReportDoesNotReleaseSlot(t *testing.T) {
	b, c := newTest(Config{})
	slow, _ := b.Allow()
	trip(t, b)
	c.Advance(10 * time.Second)
	for i := 0; i < 3; i++ {
		b.Allow()
	}
	slow(Ignore, 0)
	if _, ok := b.Allow(); ok {
		t.Fatal("stale release must not free a probe slot")
	}
}

func TestReportOnlyFirstCallCounts(t *testing.T) {
	b, _ := newTest(Config{})
	rep, _ := b.Allow()
	rep(Failure, 0)
	rep(Failure, 0)
	rep(RateLimited, 0)
	if s := b.Snapshot(); s.Requests != 1 || b.State() != Closed {
		t.Fatalf("%+v", s)
	}
}

func TestSnapshot(t *testing.T) {
	b, c := newTest(Config{})
	if s := b.Snapshot(); s.State != "closed" || s.Requests != 0 || s.FailureRatio != 0 || !s.OpenUntil.IsZero() {
		t.Fatalf("%+v", s)
	}
	do(t, b, Success, 0)
	do(t, b, Failure, 0)
	if s := b.Snapshot(); s.Requests != 2 || s.FailureRatio != 0.5 {
		t.Fatalf("%+v", s)
	}
	trip(t, b)
	s := b.Snapshot()
	if s.State != "open" || !s.OpenUntil.Equal(c.Now().Add(10*time.Second)) {
		t.Fatalf("%+v", s)
	}
}

func TestConcurrentAllow(t *testing.T) {
	b, c := newTest(Config{})
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rep, ok := b.Allow()
			if ok {
				switch i % 4 {
				case 0:
					rep(Failure, 0)
				case 1:
					rep(Success, 0)
				case 2:
					rep(Ignore, 0)
				default:
					rep(RateLimited, time.Second)
				}
			}
			b.State()
			b.Snapshot()
			if i%100 == 0 {
				c.Advance(time.Second)
			}
		}(i)
	}
	wg.Wait()
}

func TestConcurrentHalfOpenNeverExceedsProbes(t *testing.T) {
	b, c := newTest(Config{})
	trip(t, b)
	c.Advance(10 * time.Second)
	var wg sync.WaitGroup
	var mu sync.Mutex
	admitted := 0
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, ok := b.Allow(); ok {
				mu.Lock()
				admitted++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if admitted != 3 {
		t.Fatalf("admitted=%d", admitted)
	}
}
