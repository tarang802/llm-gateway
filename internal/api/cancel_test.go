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
	"sync/atomic"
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
	return gatewayWrapped(t, fp, writeTimeout, upstreamTimeout, nil)
}

// stallWriter records when a client write first blocks (takes >= 100ms), which
// marks the moment the client stopped draining its connection (a write in
// flight for 100ms or more).
type stallWriter struct {
	http.ResponseWriter
	first *atomic.Int64 // unix nanos at which the write now in flight began; 0 when idle
}

func (w stallWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// begin and end bracket a client write; the test sees a write in flight for
// 100ms or more as the stall point.
func (w stallWriter) begin() time.Time {
	start := time.Now()
	w.first.Store(start.UnixNano())
	return start
}

func (w stallWriter) end() { w.first.Store(0) }

func (w stallWriter) Write(b []byte) (int, error) {
	w.begin()
	defer w.end()
	return w.ResponseWriter.Write(b)
}

// FlushError is where a full socket usually blocks (writes only fill the
// server's 4KB buffer).
func (w stallWriter) FlushError() error {
	w.begin()
	defer w.end()
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w stallWriter) Flush() { _ = w.FlushError() }

func gatewayWrapped(t *testing.T, fp *fakeprovider.Provider, writeTimeout, upstreamTimeout time.Duration, wrap func(http.Handler) http.Handler) *httptest.Server {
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
	var h http.Handler = api.NewServer(api.Deps{Proxy: p, Router: rt, WriteTimeout: writeTimeout, Auth: stubAuth{}})
	if wrap != nil {
		h = wrap(h)
	}
	gw := httptest.NewUnstartedServer(h)
	// Linux grows a socket's send buffer to 4MB by default, so a client that
	// never reads would take many seconds to stall the gateway. A fixed small
	// buffer makes the stall quick and the same on every machine.
	gw.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetWriteBuffer(16 << 10)
		}
		return ctx
	}
	gw.Start()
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
	req := fmt.Sprintf("POST /v1/chat/completions HTTP/1.1\r\nHost: gw\r\nContent-Type: application/json\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n%s", testKey, len(body), body)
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

	resp, err := postKey(gw.URL, bigBody(1000))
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

// stallClient connects a client that never reads and returns it with the time
// the gateway's first client write blocked (the stall point).
func stallClient(t *testing.T, writeTimeout time.Duration) (*fakeprovider.Provider, *net.TCPConn, time.Time) {
	t.Helper()
	fp := fakeprovider.New(fakeprovider.Options{TokensPerSec: 100000})
	var first atomic.Int64
	gw := gatewayWrapped(t, fp, writeTimeout, 30*time.Second, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(stallWriter{w, &first}, r)
		})
	})
	c := dialStalled(t, gw.Listener.Addr().String(), bigBody(10_000_000))
	t.Cleanup(func() { c.Close() })
	// Output volume (10M tokens at 100k/s) keeps the buffers filling until a
	// write blocks; that is the stall point.
	var stall int64
	eventually(t, 30*time.Second, "a gateway write to block", func() bool {
		v := first.Load()
		if v != 0 && time.Since(time.Unix(0, v)) >= 100*time.Millisecond {
			stall = v
			return true
		}
		return false
	})
	return fp, c, time.Unix(0, stall)
}

// TestSlowClientDisconnected: with a 500ms write timeout, a client that stops
// reading is dropped and the upstream canceled within 2s of the stall, and not
// before the write timeout could have fired.
func TestSlowClientDisconnected(t *testing.T) {
	fp, c, stall := stallClient(t, 500*time.Millisecond)

	eventually(t, 10*time.Second, "upstream cancel", func() bool { return !fp.Stats().LastCancelAt.IsZero() })
	lat := fp.Stats().LastCancelAt.Sub(stall)
	t.Logf("upstream canceled %v after the stall", lat)
	if lat > 2*time.Second {
		t.Fatalf("upstream canceled %v after stall, want <= 2s", lat)
	}
	if lat < 400*time.Millisecond {
		t.Fatalf("upstream canceled %v after stall, before the 500ms write timeout", lat)
	}

	// The gateway closed the socket: draining reaches EOF or a reset, not a timeout.
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := io.Copy(io.Discard, c)
	t.Logf("drained %d bytes then %v", n, err)
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("connection still open after the upstream was canceled")
	}
	if fp.Stats().Completed != 0 {
		t.Fatal("upstream completed")
	}
}

// TestSlowClientNegativeControl: with a 10s write timeout the same stalled
// client must still be connected 2s after the stall, so the test above is
// really measuring the write deadline.
func TestSlowClientNegativeControl(t *testing.T) {
	fp, _, stall := stallClient(t, 10*time.Second)
	time.Sleep(time.Until(stall.Add(2 * time.Second)))
	if at := fp.Stats().LastCancelAt; !at.IsZero() {
		t.Fatalf("upstream canceled %v after stall with a 10s write timeout", at.Sub(stall))
	}
}

// TestMemoryPerStreamBounded is G4: 200 clients that never read cost less than
// 256KB of heap each, and everything unwinds once they leave. It bounds what
// the gateway buffers for a stalled client; the text of output it has already
// sent is kept as well, and the small socket buffers keep that part small.
func TestMemoryPerStreamBounded(t *testing.T) {
	const clients = 200
	fp := fakeprovider.New(fakeprovider.Options{TokensPerSec: 2000})
	// Long timeouts: 200 busy streams under -race can starve a stream past the
	// default 2s upstream timeouts, which is load noise, not what is measured.
	gw := gatewayWith(t, fp, 60*time.Second, 60*time.Second)

	startG := runtime.NumGoroutine()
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
	eventually(t, 15*time.Second, "warm-up streams to end", func() bool { return runtime.NumGoroutine() <= startG+10 })
	reqBase := fp.Stats().Requests

	runtime.GC()
	runtime.GC() // twice: the second sweeps what the first still saw as live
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
	runtime.GC() // twice: the second sweeps what the first still saw as live
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	// HeapAlloc after a GC is the live heap. HeapInuse also counts span
	// fragmentation, which swings by +-50% between runs in this in-process
	// harness (the fake provider's own streams live in the same heap), so it
	// is logged but the bound is asserted on live bytes.
	per := (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / streams
	inuse := (int64(after.HeapInuse) - int64(before.HeapInuse)) / streams
	t.Logf("live heap %d -> %d, per stream %d bytes (HeapInuse per stream %d), %d streams, goroutines %d -> %d",
		before.HeapAlloc, after.HeapAlloc, per, inuse, streams, baseG, runtime.NumGoroutine())
	if per >= 256*1024 {
		t.Fatalf("per-stream live heap growth %d bytes >= 256KB", per)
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
