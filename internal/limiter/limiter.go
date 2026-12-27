// Package limiter is the per-tenant token-bucket rate limiter. Admission is
// one atomic Lua script in Redis; what happens when Redis is unreachable is an
// explicit Mode.
package limiter

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed bucket.lua
var bucketLua string

// Mode is the behaviour while Redis is unreachable.
type Mode int

const (
	// FailOpen admits everything (unbounded slack while Redis is down).
	FailOpen Mode = iota
	// FailClosed rejects with ErrUnavailable (zero over-admission).
	FailClosed
	// LocalFraction runs a per-instance in-memory bucket of limit/instances.
	LocalFraction
)

// ParseMode maps the LIMITER_MODE setting to a Mode.
func ParseMode(s string) (Mode, error) {
	switch s {
	case "fail_open":
		return FailOpen, nil
	case "fail_closed":
		return FailClosed, nil
	case "local_fraction":
		return LocalFraction, nil
	}
	return 0, fmt.Errorf("unknown limiter mode %q", s)
}

// ErrUnavailable is returned in FailClosed mode when Redis cannot be reached.
var ErrUnavailable = errors.New("limiter: redis unavailable")

// redisTimeout bounds each Redis call so an outage is detected quickly.
const redisTimeout = 200 * time.Millisecond

// Decision is the outcome of one admission attempt.
type Decision struct {
	Allowed bool
	// Degraded is set when the decision was made without Redis.
	Degraded bool
	// RetryAfter is how long until a token is available; zero when allowed.
	RetryAfter time.Duration
}

// Limiter admits requests per tenant.
type Limiter struct {
	rdb    *redis.Client
	mode   Mode
	script *redis.Script
	local  *localBuckets
	down   *downState // nil in FailClosed, which always tries Redis
}

// New returns a Limiter on rdb. instances is the gateway instance count, used
// by LocalFraction to split the limit.
func New(rdb *redis.Client, mode Mode, instances int) *Limiter {
	l := &Limiter{
		rdb:    rdb,
		mode:   mode,
		script: redis.NewScript(bucketLua),
		local:  newLocalBuckets(instances, time.Now),
	}
	if mode != FailClosed {
		// FailClosed has no cooldown: skipping Redis there would stretch a
		// blip into a second of rejected requests.
		l.down = &downState{now: time.Now}
	}
	return l
}

// Allow takes one token from the tenant's bucket (capacity burst, refill
// rpm/60 per second). burst <= 0 means burst = rpm. It returns the caller's
// own context error if ctx ends; any other Redis failure is handled per Mode.
// After downAfter consecutive failures, FailOpen and LocalFraction decide
// without Redis and try it again only once per downCooldown.
func (l *Limiter) Allow(ctx context.Context, tenant string, rpm, burst int) (Decision, error) {
	if burst <= 0 {
		burst = rpm
	}
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	if l.down != nil && l.down.skip() {
		return l.withoutRedis(tenant, rpm, burst, nil)
	}
	rctx, cancel := context.WithTimeout(ctx, redisTimeout)
	defer cancel()
	ratePerMs := float64(rpm) / 60 / 1000
	res, err := l.script.Run(rctx, l.rdb, []string{"bucket:" + tenant},
		strconv.FormatFloat(ratePerMs, 'g', 17, 64), burst).Slice()
	if err == nil && len(res) == 3 {
		if l.down != nil {
			l.down.ok()
		}
		allowed, _ := res[0].(int64)
		retryMs, _ := res[2].(int64)
		return Decision{Allowed: allowed == 1, RetryAfter: time.Duration(retryMs) * time.Millisecond}, nil
	}
	if err == nil {
		err = fmt.Errorf("limiter: unexpected script reply %v", res)
	}
	if cerr := ctx.Err(); cerr != nil {
		return Decision{}, cerr
	}
	if l.down != nil {
		l.down.failed()
	}
	return l.withoutRedis(tenant, rpm, burst, err)
}

// withoutRedis decides per Mode; err is the Redis failure, if one was seen.
func (l *Limiter) withoutRedis(tenant string, rpm, burst int, err error) (Decision, error) {
	switch l.mode {
	case FailOpen:
		return Decision{Allowed: true, Degraded: true}, nil
	case LocalFraction:
		return l.local.allow(tenant, rpm, burst), nil
	default:
		return Decision{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
}
