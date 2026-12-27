package limiter

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// downLimiter returns a limiter whose Redis refuses every connection, the
// number of dials so far, and a settable clock.
func downLimiter(t *testing.T, mode Mode) (l *Limiter, dials *atomic.Int64, advance func(time.Duration)) {
	t.Helper()
	dials = &atomic.Int64{}
	rdb := redis.NewClient(&redis.Options{
		MaxRetries:            -1,
		ContextTimeoutEnabled: true,
		PoolSize:              1000, // go-redis stops dialing after PoolSize errors
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			dials.Add(1)
			return nil, errors.New("refused")
		},
	})
	t.Cleanup(func() { rdb.Close() })
	l = New(rdb, mode, 1)
	now := time.Unix(1000, 0)
	if l.down != nil {
		l.down.now = func() time.Time { return now }
	}
	return l, dials, func(d time.Duration) { now = now.Add(d) }
}

func TestDownCooldownSkipsRedis(t *testing.T) {
	for _, mode := range []Mode{FailOpen, LocalFraction} {
		l, dials, advance := downLimiter(t, mode)
		call := func() {
			t.Helper()
			if d, err := l.Allow(context.Background(), "t", 6000, 100); err != nil || !d.Allowed || !d.Degraded {
				t.Fatalf("mode %d: %+v %v, want a degraded admission", mode, d, err)
			}
		}
		for i := 0; i < 20; i++ {
			call()
		}
		if n := dials.Load(); n != downAfter {
			t.Fatalf("mode %d: %d Redis tries for 20 calls, want %d", mode, n, downAfter)
		}
		// Each cooldown ends with one try, not a stampede.
		for i := int64(1); i <= 2; i++ {
			advance(downCooldown)
			for j := 0; j < 5; j++ {
				call()
			}
			if n := dials.Load(); n != downAfter+i {
				t.Fatalf("mode %d: %d tries after %d cooldowns, want %d", mode, n, i, downAfter+i)
			}
		}
	}
}

// Fail closed keeps trying: skipping would turn a blip into a second of 503s.
func TestFailClosedHasNoCooldown(t *testing.T) {
	l, dials, _ := downLimiter(t, FailClosed)
	for i := 0; i < 10; i++ {
		if _, err := l.Allow(context.Background(), "t", 60, 3); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("err = %v, want ErrUnavailable", err)
		}
	}
	if n := dials.Load(); n != 10 {
		t.Fatalf("%d Redis tries for 10 calls, want 10", n)
	}
}

func TestSuccessClearsFailures(t *testing.T) {
	d := downState{now: time.Now}
	for i := 0; i < 5; i++ {
		d.failed()
		d.failed()
		d.ok()
	}
	if d.skip() {
		t.Fatal("cooldown started without consecutive failures")
	}
}
