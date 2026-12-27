package proxy_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// textSink records what the client would see.
type textSink struct {
	mu    sync.Mutex
	start time.Time
	first time.Duration // time from start to the first Send
	text  strings.Builder
	n     int
}

func newTextSink() *textSink { return &textSink{start: time.Now()} }

func (s *textSink) Send(c upstream.Chunk) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.n == 0 {
		s.first = time.Since(s.start)
	}
	s.n++
	s.text.WriteString(c.Text)
	return nil
}

func (s *textSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.text.String()
}

// toks is "tok0001 tok0002 … tok00nn ".
func toks(from, to int) string {
	var b strings.Builder
	for i := from; i <= to; i++ {
		fmt.Fprintf(&b, "tok%04d ", i)
	}
	return b.String()
}

// pair returns deployments a (always tried first) and b.
func pair(a, b provider) []config.Deployment {
	return []config.Deployment{dep("a", a, 1_000_000), dep("b", b, 1)}
}

// recordingExtend records every extension and answers with err.
type recordingExtend struct {
	mu    sync.Mutex
	calls []int64
	err   error
}

func (r *recordingExtend) fn(_ context.Context, extra int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, extra)
	return r.err
}

func (r *recordingExtend) got() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.calls...)
}

// stallFirstSend makes the writer lag the reader on the first attempt: it
// holds the first Send until that attempt's upstream has failed.
func stallFirstSend() func(<-chan struct{}) {
	var once sync.Once
	return func(failed <-chan struct{}) {
		once.Do(func() {
			select {
			case <-failed:
			case <-time.After(5 * time.Second):
			}
		})
	}
}

func TestStrategyAErrorFrame(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{DropAfterK: 3})
	b := startProvider(t, fakeprovider.Options{})
	p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyA})
	s := newTextSink()
	out := p.Serve(context.Background(), req(16), s)
	// Flushed > 0 with an error is what the API turns into an error frame.
	if out.Err == nil || out.ErrKind != upstream.KindDropped || out.Flushed != 3 || out.Attempts != 1 {
		t.Fatalf("out = %+v", out)
	}
	if out.Strategy != proxy.StrategyA || out.FailoverUsed {
		t.Fatalf("strategy %q failover %v", out.Strategy, out.FailoverUsed)
	}
	if s.String() != toks(1, 3) {
		t.Fatalf("client text %q", s.String())
	}
	if n := b.fp.Stats().Requests; n != 0 {
		t.Fatalf("B got %d requests", n)
	}
}

func TestStrategyBRestartsWhenNothingFlushed(t *testing.T) {
	t.Run("B restarts on the fallback", func(t *testing.T) {
		a := startProvider(t, fakeprovider.Options{DropAfterK: 3})
		b := startProvider(t, fakeprovider.Options{})
		ext := &recordingExtend{}
		p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyB, BeforeFirstSend: stallFirstSend()})
		s := newTextSink()
		out := p.Serve(context.Background(), req(16), s, proxy.WithExtend(ext.fn))
		if out.Err != nil || !out.FailoverUsed || out.Attempts != 2 {
			t.Fatalf("out = %+v", out)
		}
		if got := strings.Join(out.Deployments, ","); got != "a,b" {
			t.Fatalf("deployments %s", got)
		}
		if s.String() != toks(1, 16) {
			t.Fatalf("client text %q", s.String())
		}
		// The restart pays B's maximum again: original input, full max_tokens.
		want := budget.MaxCost(dep("b", b, 1), budget.EstimateInputTokens(req(16).Messages), 16)
		if got := ext.got(); len(got) != 1 || got[0] != want {
			t.Fatalf("extensions %v, want [%d]", got, want)
		}
		if len(out.PerDeployment) != 2 || out.PerDeployment[0].Deployment != "a" || out.PerDeployment[0].OutputText != toks(1, 3) ||
			out.PerDeployment[1].Deployment != "b" || out.PerDeployment[1].Usage.CompletionTokens != 16 {
			t.Fatalf("per deployment %+v", out.PerDeployment)
		}
	})
	t.Run("A under the same lag flushes and errors", func(t *testing.T) {
		a := startProvider(t, fakeprovider.Options{DropAfterK: 3})
		b := startProvider(t, fakeprovider.Options{})
		p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyA, BeforeFirstSend: stallFirstSend()})
		out := p.Serve(context.Background(), req(16), newTextSink())
		if out.Err == nil || out.Flushed != 3 || out.Attempts != 1 || out.FailoverUsed {
			t.Fatalf("out = %+v", out)
		}
	})
	t.Run("B refused extension behaves as A", func(t *testing.T) {
		a := startProvider(t, fakeprovider.Options{DropAfterK: 3})
		b := startProvider(t, fakeprovider.Options{})
		ext := &recordingExtend{err: budget.ErrInsufficient}
		p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyB, BeforeFirstSend: stallFirstSend()})
		out := p.Serve(context.Background(), req(16), newTextSink(), proxy.WithExtend(ext.fn))
		if out.Err == nil || out.Flushed != 0 || out.Attempts != 1 || out.FailoverUsed {
			t.Fatalf("out = %+v", out)
		}
		if n := b.fp.Stats().Requests; n != 0 {
			t.Fatalf("B got %d requests", n)
		}
	})
}

func TestStrategyCSplices(t *testing.T) {
	// A is paced so its first chunk is flushed long before it drops.
	a := startProvider(t, fakeprovider.Options{DropAfterK: 5, TokensPerSec: 100})
	b := startProvider(t, fakeprovider.Options{})
	ext := &recordingExtend{}
	p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyC})
	s := newTextSink()
	out := p.Serve(context.Background(), req(16), s, proxy.WithExtend(ext.fn))
	if out.Err != nil || !out.FailoverUsed || out.Attempts != 2 || out.Strategy != proxy.StrategyC {
		t.Fatalf("out = %+v", out)
	}
	if s.String() != toks(1, 16) {
		t.Fatalf("client text %q, want %q", s.String(), toks(1, 16))
	}
	if out.OutputText != toks(1, 16) {
		t.Fatalf("outcome text %q", out.OutputText)
	}
	// Continuation: original messages + the sent text, 16 - 5 tokens left plus
	// 5 the fallback may spend repeating what was sent. This one repeats
	// nothing, so the surplus is trimmed from the client's text.
	contMsgs := append(req(16).Messages, upstream.Message{Role: "assistant", Content: toks(1, 5)})
	want := budget.MaxCost(dep("b", b, 1), budget.EstimateInputTokens(contMsgs), 16)
	if got := ext.got(); len(got) != 1 || got[0] != want {
		t.Fatalf("extensions %v, want [%d]", got, want)
	}
	if len(out.PerDeployment) != 2 || out.PerDeployment[0].Deployment != "a" || out.PerDeployment[1].Deployment != "b" {
		t.Fatalf("per deployment %+v", out.PerDeployment)
	}
	if u := out.PerDeployment[1].Usage; u.CompletionTokens != 16 {
		t.Fatalf("continuation usage %+v, want 16 completion tokens", u)
	}
	if out.PerDeployment[0].OutputText != toks(1, 5) || out.PerDeployment[0].EstInputTokens != budget.EstimateInputTokens(req(16).Messages) ||
		out.PerDeployment[1].EstInputTokens != budget.EstimateInputTokens(contMsgs) {
		t.Fatalf("per deployment %+v", out.PerDeployment)
	}
	if out.Usage.CompletionTokens != 16 {
		t.Fatalf("summed usage %+v", out.Usage)
	}
}

func TestStrategyCBudgetRefusedFallsBackToA(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{DropAfterK: 5, TokensPerSec: 100})
	b := startProvider(t, fakeprovider.Options{})
	ext := &recordingExtend{err: budget.ErrInsufficient}
	p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyC})
	s := newTextSink()
	out := p.Serve(context.Background(), req(16), s, proxy.WithExtend(ext.fn))
	if out.Err == nil || out.ErrKind != upstream.KindDropped || out.Flushed != 5 || out.Attempts != 1 || out.FailoverUsed {
		t.Fatalf("out = %+v", out)
	}
	if len(ext.got()) != 1 {
		t.Fatalf("extensions %v, want one refused attempt", ext.got())
	}
	if s.String() != toks(1, 5) {
		t.Fatalf("client text %q", s.String())
	}
	if n := b.fp.Stats().Requests; n != 0 {
		t.Fatalf("B got %d requests", n)
	}
}

func TestStrategyCWithoutExtendBehavesAsA(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{DropAfterK: 5, TokensPerSec: 100})
	b := startProvider(t, fakeprovider.Options{})
	p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyC})
	out := p.Serve(context.Background(), req(16), newTextSink())
	if out.Err == nil || out.Flushed != 5 || out.Attempts != 1 || out.FailoverUsed {
		t.Fatalf("out = %+v", out)
	}
}

func TestStrategyDHidesEarlyFailure(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{DropAfterK: 3})
	b := startProvider(t, fakeprovider.Options{})
	p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyD, HoldBackN: 8})
	s := newTextSink()
	out := p.Serve(context.Background(), req(16), s)
	if out.Err != nil || !out.FailoverUsed || out.Attempts != 2 || out.Strategy != proxy.StrategyD {
		t.Fatalf("out = %+v", out)
	}
	if s.String() != toks(1, 16) {
		t.Fatalf("client text %q", s.String())
	}
	if n := b.fp.Stats().Requests; n != 1 {
		t.Fatalf("B got %d requests", n)
	}
}

func TestStrategyDLateFailureErrors(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{DropAfterK: 12})
	b := startProvider(t, fakeprovider.Options{})
	p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyD, HoldBackN: 8})
	s := newTextSink()
	out := p.Serve(context.Background(), req(16), s)
	if out.Err == nil || out.ErrKind != upstream.KindDropped || out.Flushed != 12 || out.Attempts != 1 || out.FailoverUsed {
		t.Fatalf("out = %+v", out)
	}
	if s.String() != toks(1, 12) {
		t.Fatalf("client text %q", s.String())
	}
	if n := b.fp.Stats().Requests; n != 0 {
		t.Fatalf("B got %d requests", n)
	}
}

func TestStrategyDDelaysFirstToken(t *testing.T) {
	// 50 tokens/s: one token every 20ms. Holding back 8 means the first client
	// byte waits for the 8th token, at least 7 intervals after the first.
	const interval = 20 * time.Millisecond
	run := func(st proxy.Strategy) time.Duration {
		a := startProvider(t, fakeprovider.Options{TokensPerSec: 50})
		p := newProxy([]config.Deployment{dep("a", a, 1)}, newBudget(), proxy.Options{Sleep: noSleep, Strategy: st, HoldBackN: 8})
		s := newTextSink()
		out := p.Serve(context.Background(), req(10), s)
		if out.Err != nil || s.String() != toks(1, 10) {
			t.Fatalf("%s: out = %+v text %q", st, out, s.String())
		}
		return s.first
	}
	d := run(proxy.StrategyD)
	if d < 7*interval {
		t.Fatalf("D first byte after %v, want >= %v", d, 7*interval)
	}
	if a := run(proxy.StrategyA); a >= d {
		t.Fatalf("A first byte %v not earlier than D %v", a, d)
	}
}

func TestStrategyOverridePerModel(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{DropAfterK: 3})
	b := startProvider(t, fakeprovider.Options{})
	p := newProxy(pair(a, b), newBudget(), proxy.Options{Sleep: noSleep, Strategy: proxy.StrategyA,
		Overrides: map[string]proxy.Strategy{"m": proxy.StrategyD}})
	out := p.Serve(context.Background(), req(16), newTextSink())
	if out.Strategy != proxy.StrategyD || out.Err != nil || !out.FailoverUsed {
		t.Fatalf("out = %+v", out)
	}
}

func TestParseStrategy(t *testing.T) {
	for _, s := range []string{"A", "B", "C", "D"} {
		if got, err := proxy.ParseStrategy(s); err != nil || string(got) != s {
			t.Fatalf("ParseStrategy(%q) = %q, %v", s, got, err)
		}
	}
	if _, err := proxy.ParseStrategy("E"); err == nil {
		t.Fatal("want error for E")
	}
}
