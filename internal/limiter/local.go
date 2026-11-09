package limiter

import (
	"math"
	"sync"
	"time"
)

// localBuckets holds one in-memory token bucket per tenant. Used in
// LocalFraction mode while Redis is down: each instance enforces its share
// (1/instances) of the tenant's limit.
type localBuckets struct {
	instances int
	now       func() time.Time

	mu sync.Mutex
	m  map[string]*localBucket
}

type localBucket struct {
	tokens float64
	last   time.Time
}

func newLocalBuckets(instances int, now func() time.Time) *localBuckets {
	if instances < 1 {
		instances = 1
	}
	return &localBuckets{instances: instances, now: now, m: map[string]*localBucket{}}
}

// allow takes one token from the tenant's local bucket, whose capacity is
// ceil(burst/instances) and whose refill rate is rpm/60/instances per second.
func (l *localBuckets) allow(tenant string, rpm, burst int) Decision {
	capacity := math.Ceil(float64(burst) / float64(l.instances))
	rate := float64(rpm) / 60 / float64(l.instances) // tokens per second
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.m[tenant]
	if !ok {
		b = &localBucket{tokens: capacity, last: now}
		l.m[tenant] = b
	}
	if el := now.Sub(b.last).Seconds(); el > 0 {
		b.tokens = math.Min(capacity, b.tokens+el*rate)
	}
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return Decision{Allowed: true, Degraded: true}
	}
	d := Decision{Degraded: true, RetryAfter: time.Minute}
	if rate > 0 {
		d.RetryAfter = time.Duration(math.Ceil((1 - b.tokens) / rate * float64(time.Second)))
	}
	return d
}
