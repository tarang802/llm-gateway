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
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/metrics"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.27.0"
	"go.opentelemetry.io/otel/trace"
)

// Span attributes the proxy sets beyond the GenAI semantic conventions.
const (
	attrDeployment = attribute.Key("gateway.deployment")
	attrStrategy   = attribute.Key("gateway.failover.strategy")
	attrFailover   = attribute.Key("gateway.failover.kind") // restart or continuation
	attrErrorType  = attribute.Key("error.type")
)

// Deps are the proxy's collaborators.
type Deps struct {
	Client *upstream.Client
	Router *router.Router
	Retry  *retry.Budget // nil disables retries, restarts and continuations
	// Metrics records retries and time to first token; nil records nothing.
	Metrics *metrics.Metrics
	// Tracer starts one client span per upstream attempt; nil uses the
	// global provider (a no-op unless telemetry.Setup installed one).
	Tracer trace.Tracer
}

// Options tunes the proxy.
type Options struct {
	ChanSize  int           // bounded channel size between upstream reader and client writer
	RetryBase time.Duration // backoff base (50ms)
	RetryCap  time.Duration // backoff cap (1s)
	// Sleep, when non-nil, replaces retry.Backoff: it returns the delay before
	// retry number retryIndex (0 for the first retry). Test hook.
	Sleep func(retryIndex int) time.Duration

	Strategy    Strategy            // mid-stream failover strategy; empty means A
	Overrides   map[string]Strategy // per-model strategy, keyed by requested model
	HoldBackN   int                 // chunks strategy D holds before the first flush (8)
	SpliceBound int                 // longest overlap strategy C looks for, in bytes (200)
	// BeforeFirstSend, when non-nil, runs in the writer before each attempt's
	// first Send; upstreamFailed is closed once that attempt's upstream has
	// failed. Test hook: it lets a test make the writer lag the reader.
	BeforeFirstSend func(upstreamFailed <-chan struct{})
}

// DeploymentUsage is what one attempt that received upstream data consumed.
type DeploymentUsage struct {
	Deployment     string
	Usage          upstream.Usage // zero when the upstream reported none
	OutputText     string         // all text received from the upstream, flushed or not
	EstInputTokens int            // budget.EstimateInputTokens of the attempt's request
}

// Outcome is the result of serving one request.
type Outcome struct {
	Deployments   []string          // deployment names attempted, in order
	Attempts      int               // upstream attempts made
	PerDeployment []DeploymentUsage // one entry per attempt that received upstream data
	Usage         upstream.Usage    // sum of PerDeployment usage
	OutputText    string            // text flushed to the sink, across attempts
	Flushed       int               // chunks flushed to the sink, across attempts
	Err           error
	ErrKind       upstream.Kind
	// ClientGone is true when the last attempt ended because the client went
	// away: a sink error (including a slow-client write timeout) or the
	// request context being done, backoff included.
	ClientGone   bool
	Strategy     Strategy // failover strategy applied to this request
	FailoverUsed bool     // a restart or continuation attempt was made
}

// ServeOption adjusts one Serve call.
type ServeOption func(*serveOpts)

type serveOpts struct {
	extend func(ctx context.Context, extra int64) error
}

// WithExtend lets Serve grow the request's budget reservation by extra
// micro-USD before a restart or continuation. Without it, strategy C cannot
// continue and behaves as A; B and D restarts still run.
func WithExtend(f func(ctx context.Context, extra int64) error) ServeOption {
	return func(o *serveOpts) { o.extend = f }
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
	if opts.Strategy == "" {
		opts.Strategy = StrategyA
	}
	if opts.HoldBackN <= 0 {
		opts.HoldBackN = 8
	}
	if opts.SpliceBound <= 0 {
		opts.SpliceBound = 200
	}
	if deps.Tracer == nil {
		deps.Tracer = otel.Tracer("github.com/tarang802/llm-gateway/internal/proxy")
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
// retried on another deployment while the retry budget allows; a failure after
// that is handled by the request's failover strategy (see failover.go). Every
// retry, restart and continuation passes the same gate: retry budget, backoff,
// a breaker-admitted pick of an untried deployment and, once an earlier
// attempt has consumed upstream tokens, a budget extension. If any of them
// refuses, the last attempt's outcome stands (strategy A). Serve returns once
// the stream has ended or failed; the outcome says which. ctx is the client's
// request context.
func (p *Proxy) Serve(ctx context.Context, req upstream.ChatRequest, sink stream.Sink, opts ...ServeOption) Outcome {
	var so serveOpts
	for _, o := range opts {
		o(&so)
	}
	out := Outcome{Strategy: p.strategyFor(req.Model)}
	tried := map[string]bool{}
	maxAttempts := len(p.deps.Router.Candidates(req.Model))
	if p.deps.Retry != nil {
		p.deps.Retry.RecordAttempt()
	}
	var (
		cur        = req  // the request the next attempt sends
		continuing bool   // cur continues text the client already has
		fkind      string // "restart" or "continuation": the next attempt is a failover
		content    int    // content chunks flushed so far
		limit      = -1   // content chunks a continuation may still flush
	)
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
		if continuing {
			cur, limit = continuationRequest(req, out.OutputText, content, p.opts.SpliceBound, d)
		}
		// The original reservation covers one attempt at the dearest
		// deployment; any attempt after one that consumed tokens needs more.
		if len(out.PerDeployment) > 0 && so.extend != nil {
			if err := so.extend(ctx, budget.MaxCost(d, budget.EstimateInputTokens(cur.Messages), maxTokensOf(cur))); err != nil {
				report(breaker.Ignore, 0)
				return out
			}
		}
		tried[d.Name] = true
		if fkind != "" {
			out.FailoverUsed = true
		}
		res := p.attempt(ctx, cur, sink, d, report, &out, continuing, limit, fkind)
		content += res.content

		switch p.next(&out, res, so.extend != nil) {
		case actStop:
			return out
		case actRetry: // same request, another deployment
		case actRestart:
			cur, continuing, fkind = req, false, "restart"
		case actContinue:
			continuing, fkind = true, "continuation" // cur is built once the deployment is known
		}
		if p.deps.Retry == nil || out.Attempts >= maxAttempts {
			return out
		}
		if !p.deps.Retry.TryRetry() {
			p.deps.Metrics.RetryDenied()
			return out
		}
		p.deps.Metrics.Retry()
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

// attemptResult is what Serve needs from one attempt beyond the Outcome.
type attemptResult struct {
	received  bool // the upstream stream opened (at least one event arrived)
	retryable bool // nothing received, and neither the client's fault nor a cancellation
	content   int  // content chunks this attempt flushed
}

// attempt makes one upstream attempt on d and records its result in out.
// continuing splices the stream onto out.OutputText and stops its content
// after limit chunks (-1: no limit). fkind names a failover
// attempt ("restart" or "continuation"); it is empty for a first try or retry.
func (p *Proxy) attempt(ctx context.Context, req upstream.ChatRequest, sink stream.Sink, d config.Deployment, report func(breaker.Outcome, time.Duration), out *Outcome, continuing bool, limit int, fkind string) attemptResult {
	// Every admitted attempt must report exactly once on every path, or a
	// half-open breaker wedges. Default to Ignore until an outcome is decided.
	outcome, retryAfter := breaker.Ignore, time.Duration(0)
	defer func() { report(outcome, retryAfter) }()
	out.Deployments = append(out.Deployments, d.Name)
	out.Attempts++
	out.Err, out.ErrKind, out.ClientGone = nil, upstream.KindNone, false

	ctx, span := p.deps.Tracer.Start(ctx, "attempt", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			semconv.GenAISystemKey.String(d.Adapter),
			semconv.GenAIRequestModel(d.UpstreamModel),
			attrDeployment.String(d.Name),
		))
	if fkind != "" {
		span.SetAttributes(attrStrategy.String(string(out.Strategy)), attrFailover.String(fkind))
	}
	// The span ends on every return path, after the attempt's error, if any,
	// is recorded on it.
	defer func() {
		if out.Err != nil {
			typ := out.ErrKind.String()
			span.SetAttributes(attrErrorType.String(typ))
			// An attempt the client walked away from did not fail.
			if !out.ClientGone {
				span.SetStatus(codes.Error, typ)
			}
		}
		span.End()
	}()

	actx, cancel := context.WithCancel(ctx)
	defer cancel()

	start := time.Now()
	st, err := p.deps.Client.Stream(actx, d, req)
	if err != nil {
		out.Err = err
		out.ErrKind = kind(ctx, err)
		out.ClientGone = ctx.Err() != nil
		outcome, retryAfter = verdict(out.ErrKind, err)
		return attemptResult{retryable: out.ErrKind != upstream.KindClient && out.ErrKind != upstream.KindCanceled}
	}
	ttft := time.Since(start)
	p.deps.Router.ObserveTTFT(d.Name, ttft)
	p.deps.Metrics.TTFT(ttft)
	defer st.Close()

	rs := newRecvSource(st)
	var src stream.Source = rs
	if continuing {
		src = newSpliceSource(rs, out.OutputText, p.opts.SpliceBound, limit)
	}
	// B and C drop chunks still queued when the upstream fails before the
	// first flush, so a restart starts from a clean client stream. D's window
	// is its hold-back alone: once N chunks arrived they are flushed even if
	// the upstream fails right after.
	discard := out.Strategy == StrategyB || out.Strategy == StrategyC
	as := &attemptSink{sink: sink, failed: rs.failed, hook: p.opts.BeforeFirstSend, discard: discard}
	popts := stream.Options{ChanSize: p.opts.ChanSize}
	if out.Strategy == StrategyD {
		popts.HoldBack = p.opts.HoldBackN
	}
	res := stream.Pump(actx, src, as, popts)

	// Pump has joined its reader goroutine, so rs is safe to read.
	out.Flushed += res.Flushed
	out.OutputText += res.Text
	du := DeploymentUsage{Deployment: d.Name, OutputText: rs.text.String(), EstInputTokens: budget.EstimateInputTokens(req.Messages)}
	if res.Usage != nil {
		span.SetAttributes(
			semconv.GenAIUsageInputTokens(res.Usage.PromptTokens),
			semconv.GenAIUsageOutputTokens(res.Usage.CompletionTokens),
		)
		du.Usage = *res.Usage
		out.Usage.PromptTokens += du.Usage.PromptTokens
		out.Usage.CompletionTokens += du.Usage.CompletionTokens
	}
	out.PerDeployment = append(out.PerDeployment, du)
	result := attemptResult{received: true, content: as.content}

	switch {
	case errors.Is(res.SinkErr, errDiscarded):
		out.Err = rs.err
		out.ErrKind = kind(ctx, rs.err)
		out.ClientGone = ctx.Err() != nil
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
		return result
	}
	outcome, retryAfter = verdict(out.ErrKind, out.Err)
	return result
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
	case upstream.KindServer, upstream.KindTimeout, upstream.KindDropped, upstream.KindMalformed, upstream.KindAuth:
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
