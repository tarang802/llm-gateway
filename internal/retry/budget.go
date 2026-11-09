// Package retry holds the gateway-wide retry budget and the jittered backoff.
package retry

import (
	"sync"
	"time"
)

type bucket struct {
	sec      int64
	attempts int
	retries  int
}

// Budget caps retries: over a rolling window, retries may not exceed
// ratio x first attempts plus floorPerSec x window seconds. Safe for
// concurrent use.
type Budget struct {
	ratio       float64
	floorPerSec int
	secs        int64
	now         func() time.Time

	mu      sync.Mutex
	buckets []bucket
}

// NewBudget returns a Budget over window (rounded up to whole seconds, at
// least one). now may be nil (time.Now).
func NewBudget(ratio float64, floorPerSec int, window time.Duration, now func() time.Time) *Budget {
	if now == nil {
		now = time.Now
	}
	secs := int64((window + time.Second - 1) / time.Second)
	if secs < 1 {
		secs = 1
	}
	return &Budget{ratio: ratio, floorPerSec: floorPerSec, secs: secs, now: now, buckets: make([]bucket, secs)}
}

// cur returns the bucket for the current second, resetting it if stale.
// Caller holds mu.
func (b *Budget) cur(sec int64) *bucket {
	bk := &b.buckets[int(sec%b.secs)]
	if bk.sec != sec {
		*bk = bucket{sec: sec}
	}
	return bk
}

// totals sums the live window. Caller holds mu.
func (b *Budget) totals(sec int64) (attempts, retries int) {
	oldest := sec - b.secs + 1
	for _, bk := range b.buckets {
		if bk.sec >= oldest && bk.sec <= sec {
			attempts += bk.attempts
			retries += bk.retries
		}
	}
	return
}

// RecordAttempt counts one first attempt (one client request).
func (b *Budget) RecordAttempt() {
	sec := b.now().Unix()
	b.mu.Lock()
	b.cur(sec).attempts++
	b.mu.Unlock()
}

// TryRetry reports whether one more retry fits in the budget and, if so,
// counts it.
func (b *Budget) TryRetry() bool {
	sec := b.now().Unix()
	b.mu.Lock()
	defer b.mu.Unlock()
	attempts, retries := b.totals(sec)
	if float64(retries+1) > b.ratio*float64(attempts)+float64(b.floorPerSec)*float64(b.secs) {
		return false
	}
	b.cur(sec).retries++
	return true
}

// Stats returns first attempts and retries over the live window.
func (b *Budget) Stats() (attempts, retries int) {
	sec := b.now().Unix()
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.totals(sec)
}
