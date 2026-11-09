// Package proxy serves one chat request: it picks a deployment, opens the
// upstream stream and pumps it to the caller's sink. Routing, retries,
// budgets and failover are layered in here.
package proxy

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// Deps are the proxy's collaborators.
type Deps struct {
	Client *upstream.Client
	Router *router.Router
	Retry  *retry.Budget // nil disables retries
}

// Options tunes the proxy.
type Options struct {
	ChanSize  int           // bounded channel size between upstream reader and client writer
	RetryBase time.Duration // backoff base (50ms)
	RetryCap  time.Duration // backoff cap (1s)
	// Sleep, when non-nil, replaces retry.Backoff: it returns the delay before
	// retry number retryIndex (0 for the first retry). Test hook.
	Sleep func(retryIndex int) time.Duration
}

// Outcome is the result of serving one request.
type Outcome struct {
	Deployments []string       // deployment names attempted, in order
	Attempts    int            // upstream attempts made
	Usage       upstream.Usage // zero value when the upstream reported none
	OutputText  string         // text flushed to the sink
	Flushed     int            // chunks flushed to the sink
	Err         error
	ErrKind     upstream.Kind
	// ClientGone is true when the last attempt ended because the client went
	// away: a sink error (including a slow-client write timeout) or the
	// request context being done, backoff included.
	ClientGone bool
}

// Proxy serves chat requests.
type Proxy struct {
	deps Deps
	opts Options

	rndMu sync.Mutex
	rnd   *rand.Rand
}

// New returns a Proxy.
func New(deps Deps, opts Options) *Proxy {
	if opts.ChanSize <= 0 {
		opts.ChanSize = 64
	}
	if opts.RetryBase <= 0 {
		opts.RetryBase = 50 * time.Millisecond
	}
	if opts.RetryCap <= 0 {
		opts.RetryCap = time.Second
	}
	return &Proxy{deps: deps, opts: opts, rnd: rand.New(rand.NewSource(time.Now().UnixNano()))}
}

func (p *Proxy) backoff(retryIndex int) time.Duration {
	if p.opts.Sleep != nil {
		return p.opts.Sleep(retryIndex)
	}
	p.rndMu.Lock()
	defer p.rndMu.Unlock()
	return retry.Backoff(retryIndex, p.opts.RetryBase, p.opts.RetryCap, p.rnd)
}

// Serve runs req against a deployment picked by the router and streams the
// result into sink. An attempt that fails before any upstream byte arrived is
// retried on another deployment while the retry budget allows. It returns once
// the stream has ended or failed; the outcome says which. ctx is the client's
// request context.
func (p *Proxy) Serve(ctx context.Context, req upstream.ChatRequest, sink stream.Sink) Outcome {
	var out Outcome
	tried := map[string]bool{}
	maxAttempts := len(p.deps.Router.Candidates(req.Model))
	if p.deps.Retry != nil {
		p.deps.Retry.RecordAttempt()
	}
	for retryIdx := 0; ; retryIdx++ {
		d, report, err := p.deps.Router.Pick(req.Model, tried)
		if err != nil {
			if out.Attempts > 0 && errors.Is(err, router.ErrNoHealthy) {
				return out // report the last attempt's error, not a 503
			}
			out.Err = err
			out.ErrKind = upstream.KindNone
			return out
		}
		tried[d.Name] = true
		retryable := p.attempt(ctx, req, sink, d, report, &out)
		if !retryable || p.deps.Retry == nil || out.Attempts >= maxAttempts {
			return out
		}
		if !p.deps.Retry.TryRetry() {
			return out
		}
		t := time.NewTimer(p.backoff(retryIdx))
		select {
		case <-ctx.Done():
			t.Stop()
			out.Err = ctx.Err()
			out.ErrKind = upstream.KindCanceled
			out.ClientGone = true
			return out
		case <-t.C:
		}
	}
}

// attempt makes one upstream attempt on d and records its result in out. It
// reports whether the failure is retryable: the upstream gave us nothing (the
// stream never opened) and the failure was neither the client's fault nor a
// cancellation.
func (p *Proxy) attempt(ctx context.Context, req upstream.ChatRequest, sink stream.Sink, d config.Deployment, report func(breaker.Outcome, time.Duration), out *Outcome) (retryable bool) {
	// Every admitted attempt must report exactly once on every path, or a
	// half-open breaker wedges. Default to Ignore until an outcome is decided.
	outcome, retryAfter := breaker.Ignore, time.Duration(0)
	defer func() { report(outcome, retryAfter) }()
	out.Deployments = append(out.Deployments, d.Name)
	out.Attempts++
	out.Err, out.ErrKind, out.ClientGone = nil, upstream.KindNone, false

	actx, cancel := context.WithCancel(ctx)
	defer cancel()

	start := time.Now()
	st, err := p.deps.Client.Stream(actx, d, req)
	if err != nil {
		out.Err = err
		out.ErrKind = kind(ctx, err)
		out.ClientGone = ctx.Err() != nil
		outcome, retryAfter = verdict(out.ErrKind, err)
		return out.ErrKind != upstream.KindClient && out.ErrKind != upstream.KindCanceled
	}
	p.deps.Router.ObserveTTFT(d.Name, time.Since(start))
	defer st.Close()

	res := stream.Pump(actx, st, sink, stream.Options{ChanSize: p.opts.ChanSize})
	out.Flushed = res.Flushed
	out.OutputText = res.Text
	if res.Usage != nil {
		out.Usage = *res.Usage
	}
	switch {
	case res.SinkErr != nil:
		// The client is gone; any source error is just our Close.
		out.Err = res.SinkErr
		out.ErrKind = upstream.KindCanceled
		out.ClientGone = true
	case res.SrcErr != nil:
		out.Err = res.SrcErr
		out.ErrKind = kind(ctx, res.SrcErr)
		out.ClientGone = ctx.Err() != nil
	default:
		outcome = breaker.Success
		return false
	}
	outcome, retryAfter = verdict(out.ErrKind, out.Err)
	// The stream started: that is mid-stream failure, not a pre-first-byte retry.
	return false
}

// verdict maps a failure to what the breaker should hear about it.
func verdict(k upstream.Kind, err error) (breaker.Outcome, time.Duration) {
	switch k {
	case upstream.KindRateLimited:
		var se *upstream.StatusError
		if errors.As(err, &se) {
			return breaker.RateLimited, se.RetryAfter
		}
		return breaker.RateLimited, 0
	case upstream.KindServer, upstream.KindTimeout, upstream.KindDropped, upstream.KindMalformed:
		return breaker.Failure, 0
	}
	// Canceled, and a provider 4xx (the request's fault).
	return breaker.Ignore, 0
}

func kind(parent context.Context, err error) upstream.Kind {
	if parent.Err() != nil {
		return upstream.KindCanceled
	}
	return upstream.Classify(err)
}
