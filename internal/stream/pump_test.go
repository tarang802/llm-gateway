package stream_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// sliceSource yields n numbered chunks. With failAt > 0 the failAt-th call
// returns err instead. With gate set, Next blocks until Close (a stalled
// upstream).
type sliceSource struct {
	n      int
	failAt int
	err    error
	gate   chan struct{}

	i      atomic.Int64
	closed atomic.Bool
}

func (s *sliceSource) Next() (upstream.Chunk, error) {
	if s.gate != nil {
		<-s.gate
		return upstream.Chunk{}, errors.New("closed")
	}
	if s.closed.Load() {
		return upstream.Chunk{}, errors.New("closed")
	}
	i := int(s.i.Add(1))
	if s.failAt > 0 && i == s.failAt {
		return upstream.Chunk{}, s.err
	}
	if i > s.n {
		return upstream.Chunk{}, io.EOF
	}
	c := upstream.Chunk{Data: []byte(fmt.Sprintf("%d", i)), Text: fmt.Sprintf("t%d ", i)}
	if i == s.n {
		c.Usage = &upstream.Usage{PromptTokens: 1, CompletionTokens: s.n}
	}
	return c, nil
}

func (s *sliceSource) Close() {
	if s.closed.CompareAndSwap(false, true) && s.gate != nil {
		close(s.gate)
	}
}

type recSink struct {
	mu   sync.Mutex
	got  []string
	fail int // > 0: fail on the fail-th Send
	n    int
	err  error
	slow time.Duration
}

func (r *recSink) Send(c upstream.Chunk) error {
	if r.slow > 0 {
		time.Sleep(r.slow)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.n++
	if r.fail > 0 && r.n == r.fail {
		return r.err
	}
	r.got = append(r.got, string(c.Data))
	return nil
}

func (r *recSink) sent() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n
}

func TestPumpInOrder(t *testing.T) {
	src := &sliceSource{n: 1000}
	sink := &recSink{}
	res := stream.Pump(context.Background(), src, sink, stream.Options{ChanSize: 8})
	if res.SrcErr != nil || res.SinkErr != nil {
		t.Fatalf("errs: %v %v", res.SrcErr, res.SinkErr)
	}
	if res.Flushed != 1000 || len(sink.got) != 1000 {
		t.Fatalf("flushed=%d got=%d", res.Flushed, len(sink.got))
	}
	for i, g := range sink.got {
		if g != fmt.Sprintf("%d", i+1) {
			t.Fatalf("chunk %d = %q", i, g)
		}
	}
	if res.Usage == nil || res.Usage.CompletionTokens != 1000 {
		t.Fatalf("usage = %+v", res.Usage)
	}
	if len(res.Text) == 0 {
		t.Fatal("no text")
	}
}

func TestPumpStopsReaderOnSinkError(t *testing.T) {
	sinkErr := errors.New("client gone")
	src := &sliceSource{n: 1 << 20}
	sink := &recSink{fail: 3, err: sinkErr}
	res := stream.Pump(context.Background(), src, sink, stream.Options{ChanSize: 4})
	if !errors.Is(res.SinkErr, sinkErr) {
		t.Fatalf("SinkErr = %v", res.SinkErr)
	}
	if res.Flushed != 2 {
		t.Fatalf("flushed = %d", res.Flushed)
	}
	if !src.closed.Load() {
		t.Fatal("source not closed")
	}
	// Pump has returned, so the reader must be gone: the source stops advancing.
	i := src.i.Load()
	time.Sleep(50 * time.Millisecond)
	if src.i.Load() != i {
		t.Fatal("reader goroutine still running after Pump returned")
	}
}

func TestPumpStopsOnContext(t *testing.T) {
	src := &sliceSource{gate: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan stream.Result, 1)
	go func() { done <- stream.Pump(ctx, src, &recSink{}, stream.Options{ChanSize: 2}) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case res := <-done:
		if res.SrcErr == nil {
			t.Fatal("want SrcErr on ctx cancel")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Pump did not return after cancel")
	}
	if !src.closed.Load() {
		t.Fatal("source not closed")
	}
}

func TestPumpBackpressureBounded(t *testing.T) {
	src := &sliceSource{n: 1000}
	sink := &recSink{slow: time.Millisecond}
	done := make(chan stream.Result, 1)
	go func() { done <- stream.Pump(context.Background(), src, sink, stream.Options{ChanSize: 4}) }()
	time.Sleep(30 * time.Millisecond)
	ahead := int(src.i.Load()) - sink.sent()
	// channel capacity + one blocked in the reader + one in the sink + slack for sampling
	if ahead > 4+3 {
		t.Fatalf("reader ran %d chunks ahead of sink", ahead)
	}
	<-done
}

func TestPumpHoldBack(t *testing.T) {
	boom := errors.New("boom")
	src := &sliceSource{n: 10, failAt: 3, err: boom}
	sink := &recSink{}
	res := stream.Pump(context.Background(), src, sink, stream.Options{ChanSize: 4, HoldBack: 3})
	if res.Flushed != 0 || len(sink.got) != 0 {
		t.Fatalf("flushed=%d sink=%d", res.Flushed, len(sink.got))
	}
	if !errors.Is(res.SrcErr, boom) {
		t.Fatalf("SrcErr = %v", res.SrcErr)
	}
}

func TestPumpHoldBackReleases(t *testing.T) {
	src := &sliceSource{n: 10}
	sink := &recSink{}
	res := stream.Pump(context.Background(), src, sink, stream.Options{ChanSize: 4, HoldBack: 3})
	if res.Flushed != 10 || len(sink.got) != 10 || res.SrcErr != nil {
		t.Fatalf("flushed=%d got=%d err=%v", res.Flushed, len(sink.got), res.SrcErr)
	}
}

func TestPumpHoldBackShortStream(t *testing.T) {
	src := &sliceSource{n: 2}
	sink := &recSink{}
	res := stream.Pump(context.Background(), src, sink, stream.Options{ChanSize: 4, HoldBack: 8})
	if res.Flushed != 2 || res.SrcErr != nil {
		t.Fatalf("flushed=%d err=%v", res.Flushed, res.SrcErr)
	}
}

func TestPumpErrorAfterFlushedKeepsFlushed(t *testing.T) {
	boom := errors.New("boom")
	src := &sliceSource{n: 10, failAt: 4, err: boom}
	sink := &recSink{}
	res := stream.Pump(context.Background(), src, sink, stream.Options{ChanSize: 2})
	if res.Flushed != 3 || !errors.Is(res.SrcErr, boom) {
		t.Fatalf("flushed=%d err=%v", res.Flushed, res.SrcErr)
	}
	if res.Text != "t1 t2 t3 " {
		t.Fatalf("text = %q", res.Text)
	}
}
