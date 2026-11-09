package limiter

import (
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func TestLocalBucketBurstRefill(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	lb := newLocalBuckets(1, clk.now)

	// rpm 600 = 10/s = one token per 100ms; burst 10.
	for i := 0; i < 10; i++ {
		if d := lb.allow("a", 600, 10); !d.Allowed || !d.Degraded {
			t.Fatalf("call %d: %+v, want allowed+degraded", i, d)
		}
	}
	d := lb.allow("a", 600, 10)
	if d.Allowed {
		t.Fatal("11th call admitted, want denied")
	}
	if d.RetryAfter <= 0 || d.RetryAfter > 100*time.Millisecond {
		t.Fatalf("RetryAfter = %v, want in (0,100ms]", d.RetryAfter)
	}
	clk.advance(100 * time.Millisecond)
	if !lb.allow("a", 600, 10).Allowed {
		t.Fatal("not admitted after one refill interval")
	}
	if lb.allow("a", 600, 10).Allowed {
		t.Fatal("admitted twice after one refill interval")
	}
	clk.advance(50 * time.Millisecond)
	if lb.allow("a", 600, 10).Allowed {
		t.Fatal("admitted after half an interval")
	}
	clk.advance(50 * time.Millisecond)
	if !lb.allow("a", 600, 10).Allowed {
		t.Fatal("not admitted after the second half interval")
	}
	// A long gap refills to capacity, never beyond.
	clk.advance(time.Hour)
	n := 0
	for lb.allow("a", 600, 10).Allowed {
		n++
		if n > 100 {
			t.Fatal("unbounded admissions")
		}
	}
	if n != 10 {
		t.Fatalf("after long gap admitted %d, want capacity 10", n)
	}
	// Tenants are independent.
	if !lb.allow("b", 600, 10).Allowed {
		t.Fatal("tenant b shares tenant a's bucket")
	}
}

func TestLocalBucketInstanceFraction(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	lb := newLocalBuckets(2, clk.now)
	n := 0
	for lb.allow("a", 600, 10).Allowed {
		n++
	}
	if n != 5 {
		t.Fatalf("burst admitted %d, want ceil(10/2)=5", n)
	}
	clk.advance(200 * time.Millisecond) // rate 10/2 = 5 per second
	if !lb.allow("a", 600, 10).Allowed || lb.allow("a", 600, 10).Allowed {
		t.Fatal("want exactly one admission per 200ms at half rate")
	}
	lb3 := newLocalBuckets(2, clk.now)
	n = 0
	for lb3.allow("x", 60, 5).Allowed {
		n++
	}
	if n != 3 {
		t.Fatalf("burst 5 over 2 instances admitted %d, want ceil(5/2)=3", n)
	}
}
