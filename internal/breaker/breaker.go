// Package breaker implements a per-deployment circuit breaker.
//
// The router calls Allow before using a deployment and invokes the returned
// report function exactly once with the attempt's outcome.
package breaker

import (
	"sync"
	"time"
)

// State is the breaker state.
type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half_open"
	}
	return "unknown"
}

// Outcome is the result of one attempt against a deployment.
type Outcome int

const (
	// Success counts as a healthy request.
	Success Outcome = iota
	// Failure is a 5xx, connect error or timeout.
	Failure
	// RateLimited is a 429; it counts as a failure and opens immediately.
	RateLimited
	// Ignore counts as nothing (e.g. client disconnect).
	Ignore
)

// Config tunes a breaker. Zero fields take defaults in New.
type Config struct {
	Window       time.Duration // rolling failure window (10s)
	MinRequests  int           // minimum requests in window before ratio applies (5)
	FailureRatio float64       // failures/requests that opens the breaker (0.5)
	Cooldown     time.Duration // initial open duration (10s)
	MaxCooldown  time.Duration // cap on open duration (2m)
	Probes       int           // half-open concurrency and required successes (3)
}

// Snapshot is a point-in-time view for metrics and admin endpoints.
type Snapshot struct {
	State        string    `json:"state"`
	OpenUntil    time.Time `json:"open_until"`
	FailureRatio float64   `json:"failure_ratio"`
	Requests     int       `json:"requests"`
}

type bucket struct {
	sec      int64
	ok, fail int
}

// Breaker is safe for concurrent use.
type Breaker struct {
	cfg Config
	now func() time.Time

	mu        sync.Mutex
	state     State
	gen       uint64
	openUntil time.Time
	cooldown  time.Duration

	buckets []bucket

	inflight  int // half-open: admitted probes not yet reported
	successes int // half-open: probe successes this period
}

// New returns a closed breaker. now may be nil (time.Now).
func New(cfg Config, now func() time.Time) *Breaker {
	if cfg.Window <= 0 {
		cfg.Window = 10 * time.Second
	}
	if cfg.MinRequests <= 0 {
		cfg.MinRequests = 5
	}
	if cfg.FailureRatio <= 0 {
		cfg.FailureRatio = 0.5
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 10 * time.Second
	}
	if cfg.MaxCooldown <= 0 {
		cfg.MaxCooldown = 2 * time.Minute
	}
	if cfg.Probes <= 0 {
		cfg.Probes = 3
	}
	if now == nil {
		now = time.Now
	}
	n := int((cfg.Window + time.Second - 1) / time.Second)
	return &Breaker{
		cfg:      cfg,
		now:      now,
		cooldown: cfg.Cooldown,
		buckets:  make([]bucket, n),
	}
}

// advance performs the lazy open -> half-open transition. Caller holds mu.
func (b *Breaker) advance(now time.Time) {
	if b.state == Open && !now.Before(b.openUntil) {
		b.state = HalfOpen
		b.gen++
		b.inflight = 0
		b.successes = 0
		b.openUntil = time.Time{}
	}
}

// State returns the current state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance(b.now())
	return b.state
}

// Snapshot returns the current state and window statistics.
func (b *Breaker) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.advance(now)
	ok, fail := b.counts(now)
	s := Snapshot{State: b.state.String(), Requests: ok + fail}
	if s.Requests > 0 {
		s.FailureRatio = float64(fail) / float64(s.Requests)
	}
	if b.state == Open {
		s.OpenUntil = b.openUntil
	}
	return s
}

// Allow asks to use the deployment. If ok, the caller must call report once
// with the outcome; further calls are no-ops.
func (b *Breaker) Allow() (report func(Outcome, time.Duration), ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance(b.now())
	switch b.state {
	case Open:
		return nil, false
	case HalfOpen:
		if b.inflight >= b.cfg.Probes {
			return nil, false
		}
		b.inflight++
	}
	gen := b.gen
	var once sync.Once
	return func(o Outcome, retryAfter time.Duration) {
		once.Do(func() { b.report(gen, o, retryAfter) })
	}, true
}

func (b *Breaker) report(gen uint64, o Outcome, retryAfter time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.advance(now)
	if gen != b.gen {
		return // admitted in an earlier state; nothing to update or release
	}
	switch b.state {
	case Closed:
		switch o {
		case Success:
			b.record(now, true)
			b.evaluate(now)
		case Failure:
			b.record(now, false)
			b.evaluate(now)
		case RateLimited:
			b.record(now, false)
			b.open(now, b.cfg.Cooldown, retryAfter)
		}
	case HalfOpen:
		b.inflight--
		switch o {
		case Success:
			b.successes++
			if b.successes >= b.cfg.Probes {
				b.close()
			}
		case Failure:
			b.open(now, b.cooldown*2, 0)
		case RateLimited:
			b.open(now, b.cooldown*2, retryAfter)
		}
	}
}

// open moves to Open with cooldown = max(base, retryAfter), capped. Caller holds mu.
func (b *Breaker) open(now time.Time, base, retryAfter time.Duration) {
	cd := base
	if retryAfter > 0 {
		if b.state == Closed {
			cd = retryAfter
		} else if retryAfter > cd {
			cd = retryAfter
		}
	}
	if cd > b.cfg.MaxCooldown {
		cd = b.cfg.MaxCooldown
	}
	b.state = Open
	b.gen++
	b.cooldown = cd
	b.openUntil = now.Add(cd)
	b.inflight = 0
	b.successes = 0
}

func (b *Breaker) close() {
	b.state = Closed
	b.gen++
	b.cooldown = b.cfg.Cooldown
	b.openUntil = time.Time{}
	b.inflight = 0
	b.successes = 0
	for i := range b.buckets {
		b.buckets[i] = bucket{}
	}
}

func (b *Breaker) evaluate(now time.Time) {
	ok, fail := b.counts(now)
	total := ok + fail
	if total >= b.cfg.MinRequests && float64(fail)/float64(total) >= b.cfg.FailureRatio {
		b.open(now, b.cfg.Cooldown, 0)
	}
}

func (b *Breaker) record(now time.Time, success bool) {
	sec := now.Unix()
	bk := &b.buckets[int(sec%int64(len(b.buckets)))]
	if bk.sec != sec {
		*bk = bucket{sec: sec}
	}
	if success {
		bk.ok++
	} else {
		bk.fail++
	}
}

func (b *Breaker) counts(now time.Time) (ok, fail int) {
	oldest := now.Unix() - int64(len(b.buckets)) + 1
	for _, bk := range b.buckets {
		if bk.sec >= oldest && bk.sec <= now.Unix() {
			ok += bk.ok
			fail += bk.fail
		}
	}
	return
}
