package retry_test

import (
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/retry"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newClock() *clock { return &clock{t: time.Unix(1_000_000, 0)} }

func TestBudgetRatio(t *testing.T) {
	c := newClock()
	b := retry.NewBudget(0.2, 3, 10*time.Second, c.now)
	for i := 0; i < 100; i++ {
		b.RecordAttempt()
	}
	allowed := 0
	for b.TryRetry() {
		allowed++
		if allowed > 1000 {
			t.Fatal("budget never denies")
		}
	}
	if want := 20 + 3*10; allowed != want {
		t.Fatalf("allowed %d retries, want %d", allowed, want)
	}
	if b.TryRetry() {
		t.Fatal("retry beyond budget allowed")
	}
	a, r := b.Stats()
	if a != 100 || r != allowed {
		t.Fatalf("stats = %d,%d", a, r)
	}
}

func TestBudgetFloorOnly(t *testing.T) {
	c := newClock()
	b := retry.NewBudget(0.2, 3, 10*time.Second, c.now)
	n := 0
	for b.TryRetry() {
		n++
	}
	if n != 30 {
		t.Fatalf("quiet gateway allowed %d retries, want 30", n)
	}
}

func TestBudgetWindowSlides(t *testing.T) {
	c := newClock()
	b := retry.NewBudget(0.2, 3, 10*time.Second, c.now)
	for i := 0; i < 100; i++ {
		b.RecordAttempt()
	}
	for b.TryRetry() {
	}
	c.advance(5 * time.Second)
	if b.TryRetry() {
		t.Fatal("budget replenished while the spent window is still open")
	}
	c.advance(6 * time.Second) // 11s after the activity: it has all aged out
	if a, r := b.Stats(); a != 0 || r != 0 {
		t.Fatalf("stats after window = %d,%d", a, r)
	}
	n := 0
	for b.TryRetry() {
		n++
	}
	if n != 30 {
		t.Fatalf("after sliding, allowed %d, want 30", n)
	}
}

func TestBackoffBounds(t *testing.T) {
	rnd := rand.New(rand.NewSource(7))
	base, cp := 50*time.Millisecond, time.Second
	for attempt := 0; attempt < 8; attempt++ {
		limit := base << attempt
		if limit > cp || limit <= 0 {
			limit = cp
		}
		var max time.Duration
		for i := 0; i < 10000; i++ {
			d := retry.Backoff(attempt, base, cp, rnd)
			if d < 0 || d >= limit {
				t.Fatalf("attempt %d: %v outside [0,%v)", attempt, d, limit)
			}
			if d > max {
				max = d
			}
		}
		if max < limit/2 {
			t.Fatalf("attempt %d: max sample %v suspiciously low for limit %v", attempt, max, limit)
		}
	}
	// Huge attempt numbers must not overflow.
	if d := retry.Backoff(200, base, cp, rnd); d < 0 || d >= cp {
		t.Fatalf("overflow case: %v", d)
	}
}
