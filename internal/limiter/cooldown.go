package limiter

import (
	"sync"
	"time"
)

const (
	// downAfter consecutive Redis failures start a cooldown.
	downAfter = 3
	// downCooldown is how long decisions then skip Redis between tries. It is
	// also the longest that a recovered Redis goes unnoticed.
	downCooldown = time.Second
)

// downState remembers that Redis is down, so an outage does not cost every
// request a redisTimeout.
type downState struct {
	now func() time.Time

	mu    sync.Mutex
	fails int       // consecutive failures
	until time.Time // no try before this once fails reaches downAfter
}

// skip reports whether to decide without Redis. When a cooldown has run out it
// starts the next one and lets this one caller through as the probe.
func (d *downState) skip() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.fails < downAfter {
		return false
	}
	now := d.now()
	if now.Before(d.until) {
		return true
	}
	d.until = now.Add(downCooldown)
	return false
}

func (d *downState) failed() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fails++
	if d.fails == downAfter {
		d.until = d.now().Add(downCooldown)
	}
}

func (d *downState) ok() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fails = 0
}
