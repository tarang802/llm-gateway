// Package proxy serves one chat request: it picks a deployment, opens the
// upstream stream and pumps it to the caller's sink. Routing, retries,
// budgets and failover are layered in here.
package proxy

import (
	"context"
	"errors"
	"time"

	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// Deps are the proxy's collaborators.
type Deps struct {
	Client *upstream.Client
	Router *router.Router
}

// Options tunes the proxy.
type Options struct {
	ChanSize int // bounded channel size between upstream reader and client writer
}

// Outcome is the result of serving one request.
type Outcome struct {
	Deployments []string       // deployment names attempted, in order
	Usage       upstream.Usage // zero value when the upstream reported none
	OutputText  string         // text flushed to the sink
	Flushed     int            // chunks flushed to the sink
	Err         error
	ErrKind     upstream.Kind
}

// Proxy serves chat requests.
type Proxy struct {
	deps Deps
	opts Options
}

// New returns a Proxy.
func New(deps Deps, opts Options) *Proxy {
	if opts.ChanSize <= 0 {
		opts.ChanSize = 64
	}
	return &Proxy{deps: deps, opts: opts}
}

// Serve runs req against a deployment picked by the router and streams the
// result into sink. It returns once the stream has ended or failed; the
// outcome says which. ctx is the client's request context.
func (p *Proxy) Serve(ctx context.Context, req upstream.ChatRequest, sink stream.Sink) Outcome {
	var out Outcome
	d, report, err := p.deps.Router.Pick(req.Model, nil)
	if err != nil {
		out.Err = err
		return out
	}
	// Every admitted request must report exactly once on every path, or a
	// half-open breaker wedges. Default to Ignore until an outcome is decided.
	outcome, retryAfter := breaker.Ignore, time.Duration(0)
	defer func() { report(outcome, retryAfter) }()
	out.Deployments = append(out.Deployments, d.Name)

	actx, cancel := context.WithCancel(ctx)
	defer cancel()

	start := time.Now()
	st, err := p.deps.Client.Stream(actx, d, req)
	if err != nil {
		out.Err = err
		out.ErrKind = kind(ctx, err)
		outcome, retryAfter = verdict(out.ErrKind, err)
		return out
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
	case res.SrcErr != nil:
		out.Err = res.SrcErr
		out.ErrKind = kind(ctx, res.SrcErr)
	default:
		outcome = breaker.Success
		return out
	}
	outcome, retryAfter = verdict(out.ErrKind, out.Err)
	return out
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
