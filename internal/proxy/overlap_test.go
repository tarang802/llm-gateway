package proxy_test

import (
	"context"
	"testing"

	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/proxy"
)

// TestStrategyCCompleteDespiteOverlap: a fallback that repeats part or all of
// the sent text still yields every token the client asked for, and no more.
func TestStrategyCCompleteDespiteOverlap(t *testing.T) {
	for name, fallback := range map[string]fakeprovider.Options{
		"repeats nothing":           {},
		"repeats the last 2 tokens": {ContinueOverlap: 2},
		"restates from the start":   {RestartNumbering: true},
	} {
		t.Run(name, func(t *testing.T) {
			a := startProvider(t, fakeprovider.Options{DropAfterK: 5, TokensPerSec: 100})
			b := startProvider(t, fallback)
			ext := &recordingExtend{}
			p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyC})
			s := newTextSink()
			// 48 tokens run past the 25 the splice window holds, so the limit
			// is exercised on chunks after the window too.
			out := p.Serve(context.Background(), req(48), s, proxy.WithExtend(ext.fn))
			if out.Err != nil || !out.FailoverUsed {
				t.Fatalf("out = %+v", out)
			}
			if s.String() != toks(1, 48) {
				t.Fatalf("client text %q, want %q", s.String(), toks(1, 48))
			}
		})
	}
}

// TestStrategyCStaysInsideContext: the overlap allowance never asks a
// deployment for more tokens than its context has left.
func TestStrategyCStaysInsideContext(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{DropAfterK: 5, TokensPerSec: 100})
	b := startProvider(t, fakeprovider.Options{})
	ds := pair(a, b)
	ds[1].MaxContext = budget.EstimateInputTokens(req(16).Messages) + 16 // exactly the original request
	ext := &recordingExtend{}
	p := newProxy(ds, newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyC})
	s := newTextSink()
	out := p.Serve(context.Background(), req(16), s, proxy.WithExtend(ext.fn))
	if out.Err != nil || s.String() != toks(1, 16) {
		t.Fatalf("out = %+v text %q", out, s.String())
	}
	if u := out.PerDeployment[1].Usage; u.CompletionTokens != 11 {
		t.Fatalf("continuation usage %+v, want 11 completion tokens", u)
	}
}
