// Package proxy serves one chat request: it picks a deployment, opens the
// upstream stream and pumps it to the caller's sink. Routing, retries,
// budgets and failover are layered in here.
package proxy

import (
	"context"
	"errors"

	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// ErrUnknownModel means no configured deployment serves the requested model.
var ErrUnknownModel = errors.New("proxy: unknown model")

// Deps are the proxy's collaborators.
type Deps struct {
	Client      *upstream.Client
	Deployments []config.Deployment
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

// Serve runs req against the first deployment for its model and streams the
// result into sink. It returns once the stream has ended or failed; the
// outcome says which. ctx is the client's request context.
func (p *Proxy) Serve(ctx context.Context, req upstream.ChatRequest, sink stream.Sink) Outcome {
	var out Outcome
	d, ok := p.pick(req.Model)
	if !ok {
		out.Err = ErrUnknownModel
		return out
	}
	out.Deployments = append(out.Deployments, d.Name)

	actx, cancel := context.WithCancel(ctx)
	defer cancel()

	st, err := p.deps.Client.Stream(actx, d, req)
	if err != nil {
		out.Err = err
		out.ErrKind = kind(ctx, err)
		return out
	}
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
	}
	return out
}

func (p *Proxy) pick(model string) (config.Deployment, bool) {
	for _, d := range p.deps.Deployments {
		if d.Model == model {
			return d, true
		}
	}
	return config.Deployment{}, false
}

func kind(parent context.Context, err error) upstream.Kind {
	if parent.Err() != nil {
		return upstream.KindCanceled
	}
	return upstream.Classify(err)
}
