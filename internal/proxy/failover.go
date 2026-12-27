package proxy

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// Strategy says what happens when an upstream fails after its stream opened
// (design §8). Failures before any upstream event are ordinary retries under
// every strategy.
type Strategy string

const (
	// StrategyA ends the client stream with an error frame (or the pre-stream
	// JSON error when nothing was flushed).
	StrategyA Strategy = "A"
	// StrategyB is A, plus a restart on a fallback deployment when nothing
	// has been flushed to the client yet.
	StrategyB Strategy = "B"
	// StrategyC is B, plus a continuation once something was flushed: the
	// fallback gets the original messages and the sent text as an assistant
	// prefix, and its stream is spliced onto the client's.
	StrategyC Strategy = "C"
	// StrategyD holds back the first HoldBackN chunks; a failure inside that
	// window restarts silently on a fallback, a later one is handled as A.
	StrategyD Strategy = "D"
)

// ParseStrategy accepts "A", "B", "C" or "D".
func ParseStrategy(s string) (Strategy, error) {
	switch st := Strategy(s); st {
	case StrategyA, StrategyB, StrategyC, StrategyD:
		return st, nil
	}
	return "", fmt.Errorf("proxy: unknown failover strategy %q (want A, B, C or D)", s)
}

func (p *Proxy) strategyFor(model string) Strategy {
	if st, ok := p.opts.Overrides[model]; ok {
		return st
	}
	return p.opts.Strategy
}

type action int

const (
	actStop     action = iota
	actRetry           // nothing received: same request on another deployment
	actRestart         // received but nothing flushed: original request again
	actContinue        // something flushed: continuation request, spliced
)

// next decides what follows an attempt, given the strategy and whether the
// reservation can be extended (a continuation needs that).
func (p *Proxy) next(out *Outcome, r attemptResult, canExtend bool) action {
	switch {
	case out.Err == nil:
		return actStop
	case !r.received:
		if r.retryable {
			return actRetry
		}
		return actStop
	case out.ClientGone || out.ErrKind == upstream.KindCanceled || out.ErrKind == upstream.KindClient:
		return actStop
	}
	switch out.Strategy {
	case StrategyB, StrategyD:
		if out.Flushed == 0 {
			return actRestart
		}
	case StrategyC:
		if out.Flushed == 0 {
			return actRestart
		}
		if canExtend {
			return actContinue
		}
	}
	return actStop
}

// continuationRequest is orig plus the text the client has as an assistant
// prefix. It asks for the tokens not yet produced (at least one) plus an
// allowance for tokens the fallback may spend repeating that text, which the
// splice removes. limit is the number of content chunks the client may still
// get, or -1 when orig sets no max_tokens; the splice trims the rest.
//
// The allowance is the number of sent tokens that fit in the splice window of
// bound bytes, cut to what d's context has left after the original request.
func continuationRequest(orig upstream.ChatRequest, sent string, contentFlushed, bound int, d config.Deployment) (r upstream.ChatRequest, limit int) {
	r = orig
	r.Messages = append(append([]upstream.Message(nil), orig.Messages...), upstream.Message{Role: "assistant", Content: sent})
	if orig.MaxTokens == nil {
		return r, -1
	}
	limit = max(*orig.MaxTokens-contentFlushed, 1)
	allowance := contentFlushed
	if len(sent) > bound {
		allowance = (contentFlushed*bound + len(sent) - 1) / len(sent)
	}
	room := d.MaxContext - budget.EstimateInputTokens(orig.Messages) - contentFlushed - limit
	n := limit + max(min(allowance, room), 0)
	r.MaxTokens = &n
	return r, limit
}

func maxTokensOf(r upstream.ChatRequest) int {
	if r.MaxTokens == nil {
		return 0
	}
	return *r.MaxTokens
}

// recvSource records everything an attempt received from the upstream: its
// text (for settling when no usage arrives) and its failure. Next runs on
// Pump's reader goroutine; read text and err only after Pump returns.
type recvSource struct {
	src    stream.Source
	text   strings.Builder
	err    error
	failed chan struct{} // closed when the upstream fails (not on a clean end)
}

func newRecvSource(src stream.Source) *recvSource {
	return &recvSource{src: src, failed: make(chan struct{})}
}

func (r *recvSource) Next() (upstream.Chunk, error) {
	c, err := r.src.Next()
	if err != nil {
		if err != io.EOF && r.err == nil {
			r.err = err
			close(r.failed)
		}
		return c, err
	}
	r.text.WriteString(c.Text)
	return c, nil
}

func (r *recvSource) Close() { r.src.Close() }

// errDiscarded stops a Pump whose upstream failed before its first flush.
var errDiscarded = errors.New("proxy: upstream failed before the first flush")

// attemptSink forwards one attempt's chunks to the client sink and counts
// content chunks. With discard set, it refuses the attempt's first chunk if the
// upstream has already failed, so a restart starts from a clean client stream.
type attemptSink struct {
	sink    stream.Sink
	failed  <-chan struct{}
	hook    func(<-chan struct{})
	discard bool

	sent, content int
}

func (a *attemptSink) Send(c upstream.Chunk) error {
	if a.sent == 0 {
		if a.hook != nil {
			a.hook(a.failed)
		}
		if a.discard {
			select {
			case <-a.failed:
				return errDiscarded
			default:
			}
		}
	}
	if err := a.sink.Send(c); err != nil {
		return err
	}
	a.sent++
	if c.Text != "" {
		a.content++
	}
	return nil
}
