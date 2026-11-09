package api_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func eventually(t *testing.T, d time.Duration, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// gatewayWith builds a gateway in front of one fake provider.
func gatewayWith(t *testing.T, fp *fakeprovider.Provider, writeTimeout, upstreamTimeout time.Duration) *httptest.Server {
	t.Helper()
	up := httptest.NewServer(fp)
	t.Cleanup(up.Close)
	ds := []config.Deployment{{Name: "fake", Adapter: "openai", BaseURL: up.URL, Model: "gpt-small",
		UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000}}
	rt := router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	p := proxy.New(proxy.Deps{
		Client: upstream.NewClient(&http.Client{}, upstreamTimeout, upstreamTimeout),
		Router: rt,
	}, proxy.Options{ChanSize: 64})
	gw := httptest.NewServer(api.NewServer(api.Deps{Proxy: p, Router: rt, WriteTimeout: writeTimeout}))
	t.Cleanup(gw.Close)
	return gw
}

func bigBody(maxTokens int) string {
	return fmt.Sprintf(`{"model":"gpt-small","stream":true,"max_tokens":%d,"messages":[{"role":"user","content":"hi"}]}`, maxTokens)
}

// dialStalled opens a raw TCP client that sends a valid request and never reads.
func dialStalled(t *testing.T, addr string, body string) *net.TCPConn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	tc := c.(*net.TCPConn)
	_ = tc.SetReadBuffer(4096)
	req := fmt.Sprintf("POST /v1/chat/completions HTTP/1.1\r\nHost: gw\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	if _, err := tc.Write([]byte(req)); err != nil {
		t.Fatal(err)
	}
	return tc
}

// TestDisconnectCancelsUpstream is G2: closing the client cancels the upstream
// call within 200ms.
func TestDisconnectCancelsUpstream(t *testing.T) {
	fp := fakeprovider.New(fakeprovider.Options{TokensPerSec: 20})
	gw := gatewayWith(t, fp, 5*time.Second, 2*time.Second)

	resp, err := http.Post(gw.URL+"/v1/chat/completions", "application/json", strings.NewReader(bigBody(1000)))
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(resp.Body)
	for got := 0; got < 3; {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if strings.HasPrefix(line, "data: {") {
			got++
		}
	}
	closeAt := time.Now()
	resp.Body.Close()
	http.DefaultClient.CloseIdleConnections()

	eventually(t, 3*time.Second, "upstream cancel", func() bool { return !fp.Stats().LastCancelAt.IsZero() })
	st := fp.Stats()
	lat := st.LastCancelAt.Sub(closeAt)
	t.Logf("cancel latency: %v", lat)
	if lat >= 200*time.Millisecond {
		t.Fatalf("upstream saw cancel %v after client close, want < 200ms", lat)
	}
	if st.Completed != 0 {
		t.Fatalf("upstream completed %d streams", st.Completed)
	}
}

// TestSlowClientDisconnected: a client that stops reading is dropped after the
// write timeout and the upstream call is canceled.
func TestSlowClientDisconnected(t *testing.T) {
	fp := fakeprovider.New(fakeprovider.Options{TokensPerSec: 100000})
	gw := gatewayWith(t, fp, 500*time.Millisecond, 2*time.Second)

	c := dialStalled(t, gw.Listener.Addr().String(), bigBody(10_000_000))
	defer c.Close()
	start := time.Now()

	// The client never reads, so the gateway's socket buffers fill and the
	// write deadline must fire. The upstream then sees its request canceled.
	eventually(t, 15*time.Second, "upstream cancel after stall", func() bool { return !fp.Stats().LastCancelAt.IsZero() })
	t.Logf("upstream canceled %v after client stalled", time.Since(start))

	// The gateway closed its side: draining the client socket reaches EOF/reset.
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := io.Copy(io.Discard, c)
	t.Logf("drained %d bytes then %v", n, err)
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("connection still open 2s after the upstream was canceled")
	}
	if fp.Stats().Completed != 0 {
		t.Fatal("upstream completed")
	}
}

// TestMemoryPerStreamBounded is G4: 200 clients that never read cost less than
// 256KB of heap each, and everything unwinds once they leave.
func TestMemoryPerStreamBounded(t *testing.T) {
	const clients = 200
	fp := fakeprovider.New(fakeprovider.Options{TokensPerSec: 2000})
	// Long timeouts: 200 busy streams under -race can starve a stream past the
	// default 2s upstream timeouts, which is load noise, not what is measured.
	gw := gatewayWith(t, fp, 60*time.Second, 60*time.Second)

	// Warm up with a few streams so one-time runtime and library allocations
	// (type caches, pools, race-detector state) are in the baseline.
	var warm []*net.TCPConn
	for i := 0; i < 10; i++ {
		warm = append(warm, dialStalled(t, gw.Listener.Addr().String(), bigBody(10_000_000)))
	}
	eventually(t, 30*time.Second, "warm-up requests", func() bool { return fp.Stats().Requests >= 10 })
	time.Sleep(time.Second)
	for _, c := range warm {
		c.Close()
	}
	eventually(t, 15*time.Second, "warm-up streams to end", func() bool { return runtime.NumGoroutine() < 40 })
	reqBase := fp.Stats().Requests

	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseG := runtime.NumGoroutine()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	conns := make([]*net.TCPConn, 0, clients)
	for i := 0; i < clients; i++ {
		conns = append(conns, dialStalled(t, gw.Listener.Addr().String(), bigBody(10_000_000)))
	}
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()
	// A few connections can lag in the kernel accept queue under -race; 95% is plenty.
	eventually(t, 30*time.Second, "upstream requests", func() bool { return fp.Stats().Requests-reqBase >= clients*95/100 })
	time.Sleep(3 * time.Second)
	streams := fp.Stats().Requests - reqBase

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapInuse) - int64(before.HeapInuse)
	per := growth / streams
	t.Logf("HeapInuse %d -> %d, per stream %d bytes (%d streams), goroutines %d -> %d",
		before.HeapInuse, after.HeapInuse, per, streams, baseG, runtime.NumGoroutine())
	if per >= 256*1024 {
		t.Fatalf("per-stream heap growth %d bytes >= 256KB", per)
	}

	for _, c := range conns {
		c.Close()
	}
	eventually(t, 15*time.Second, "goroutines to return to baseline", func() bool {
		return runtime.NumGoroutine() <= baseG+10
	})
}

// TestDisconnectDuringBackoff: a client that leaves while the proxy waits out a
// backoff never causes a request to the next deployment. It calls proxy.Serve
// directly with a cancelable context to observe the Outcome.
func TestDisconnectDuringBackoff(t *testing.T) {
	startFP := func(o fakeprovider.Options) (*fakeprovider.Provider, string) {
		fp := fakeprovider.New(o)
		srv := httptest.NewServer(fp)
		t.Cleanup(srv.Close)
		return fp, srv.URL
	}
	fa, ua := startFP(fakeprovider.Options{Rate5xx: 1})
	fb, ub := startFP(fakeprovider.Options{})
	ds := []config.Deployment{
		{Name: "a", Adapter: "openai", BaseURL: ua, Model: "gpt-small", UpstreamModel: "gpt-small", Weight: 1_000_000, MaxContext: 1000},
		{Name: "b", Adapter: "openai", BaseURL: ub, Model: "gpt-small", UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000},
	}
	rt := router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	p := proxy.New(proxy.Deps{
		Client: upstream.NewClient(&http.Client{}, 2*time.Second, 2*time.Second),
		Router: rt,
		Retry:  retry.NewBudget(0.2, 3, 10*time.Second, nil),
	}, proxy.Options{Sleep: func(int) time.Duration { return time.Second }})

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	n := 5
	start := time.Now()
	out := p.Serve(ctx, upstream.ChatRequest{Model: "gpt-small", Stream: true, MaxTokens: &n,
		Messages: []upstream.Message{{Role: "user", Content: "hi"}}}, discardSink{})
	if time.Since(start) > 800*time.Millisecond {
		t.Fatalf("Serve took %v; backoff ignored cancel", time.Since(start))
	}
	if fa.Stats().Requests != 1 {
		t.Fatalf("A requests = %d", fa.Stats().Requests)
	}
	if got := fb.Stats().Requests; got != 0 {
		t.Fatalf("B received %d requests after client left", got)
	}
	if !out.ClientGone || out.ErrKind != upstream.KindCanceled {
		t.Fatalf("out = %+v", out)
	}
}

type discardSink struct{}

func (discardSink) Send(upstream.Chunk) error { return nil }
