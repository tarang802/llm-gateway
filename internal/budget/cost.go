// Package budget reserves money before an upstream call and settles it after,
// so a tenant's settled spend never exceeds its budget at any concurrency. All
// amounts are int64 micro-USD; prices are micro-USD per 1,000 tokens.
package budget

import (
	"errors"

	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// perMessageOverhead is added to each message's byte length when estimating
// input tokens.
const perMessageOverhead = 8

var (
	// ErrPromptTooLong means the estimated prompt fills the deployment's context.
	ErrPromptTooLong = errors.New("budget: prompt does not fit the model context")
	// ErrBadMaxTokens means the client asked for max_tokens <= 0.
	ErrBadMaxTokens = errors.New("budget: max_tokens must be positive")
)

// EstimateInputTokens is the UTF-8 byte length of every message's content plus
// a fixed overhead per message. Byte length is an upper bound on BPE token
// count, so the estimate never undercounts.
func EstimateInputTokens(msgs []upstream.Message) int {
	n := 0
	for _, m := range msgs {
		n += len(m.Content) + perMessageOverhead
	}
	return n
}

// ClampMaxTokens returns the max_tokens to send upstream: the requested value
// (nil means unbounded) capped at the context left after the prompt.
func ClampMaxTokens(requested *int, maxContext, inputTokens int) (int, error) {
	if inputTokens >= maxContext {
		return 0, ErrPromptTooLong
	}
	room := maxContext - inputTokens
	if requested == nil {
		return room, nil
	}
	if *requested <= 0 {
		return 0, ErrBadMaxTokens
	}
	return min(*requested, room), nil
}

func ceilDiv(a, b int64) int64 { return (a + b - 1) / b }

func cost(d config.Deployment, in, out int) int64 {
	return ceilDiv(int64(in)*d.PriceIn, 1000) + ceilDiv(int64(out)*d.PriceOut, 1000)
}

// MaxCost is the most a request can cost on d: the estimated input plus
// maxTokens of output, each term rounded up.
func MaxCost(d config.Deployment, inputTokens, maxTokens int) int64 {
	return cost(d, inputTokens, maxTokens)
}

// Actual is what usage costs on d, by the same formula as MaxCost. Usage is
// provider-reported, so each count is clamped to [0, d.MaxContext] first: a
// negative count cannot refund money, and an absurd one cannot overflow.
func Actual(d config.Deployment, u upstream.Usage) int64 {
	return cost(d, clampTokens(u.PromptTokens, d.MaxContext), clampTokens(u.CompletionTokens, d.MaxContext))
}

func clampTokens(n, maxContext int) int {
	n = max(n, 0)
	if maxContext > 0 {
		n = min(n, maxContext)
	}
	return n
}
