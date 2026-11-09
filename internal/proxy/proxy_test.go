package proxy

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func TestVerdict(t *testing.T) {
	rl := &upstream.StatusError{Code: 429, RetryAfter: 7 * time.Second}
	cases := []struct {
		name  string
		kind  upstream.Kind
		err   error
		want  breaker.Outcome
		after time.Duration
	}{
		{"success", upstream.KindNone, nil, breaker.Ignore, 0},
		{"rate limited with Retry-After", upstream.KindRateLimited, rl, breaker.RateLimited, 7 * time.Second},
		{"rate limited wrapped", upstream.KindRateLimited, fmt.Errorf("wrap: %w", rl), breaker.RateLimited, 7 * time.Second},
		{"rate limited without status", upstream.KindRateLimited, errors.New("x"), breaker.RateLimited, 0},
		{"server", upstream.KindServer, errors.New("x"), breaker.Failure, 0},
		{"timeout", upstream.KindTimeout, errors.New("x"), breaker.Failure, 0},
		{"dropped", upstream.KindDropped, errors.New("x"), breaker.Failure, 0},
		{"malformed", upstream.KindMalformed, errors.New("x"), breaker.Failure, 0},
		{"canceled", upstream.KindCanceled, errors.New("x"), breaker.Ignore, 0},
		{"client", upstream.KindClient, errors.New("x"), breaker.Ignore, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, after := verdict(c.kind, c.err)
			if got != c.want || after != c.after {
				t.Fatalf("verdict = %v,%v want %v,%v", got, after, c.want, c.after)
			}
		})
	}
}
