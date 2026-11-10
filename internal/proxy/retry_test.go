package proxy_test

import (
	"context"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

type sink struct {
	mu sync.Mutex
	n  int
}

func (s *sink) Send(c upstream.Chunk) error {
	s.mu.Lock()
	s.n++
	s.mu.Unlock()
	return nil
}

type provider struct {
	fp  *fakeprovider.Provider
	url string
}

func startProvider(t *testing.T, o fakeprovider.Options) provider {
	t.Helper()
	fp := fakeprovider.New(o)
	srv := httptest.NewServer(fp)
	t.Cleanup(srv.Close)
	return provider{fp, srv.URL}
}

func dep(name string, p provider, weight int) config.Deployment {
	return config.Deployment{Name: name, Adapter: "openai", BaseURL: p.url, Model: "m", UpstreamModel: "m", Weight: weight, MaxContext: 1000}
}

func newRouter(ds []config.Deployment) *router.Router {
	return router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
}

func newProxy(ds []config.Deployment, budget *retry.Budget, opts proxy.Options) *proxy.Proxy {
	return proxy.New(proxy.Deps{
		Client: upstream.NewClient(&http.Client{}, 2*time.Second, 2*time.Second),
		Router: newRouter(ds),
		Retry:  budget,
	}, opts)
}

func req(n int) upstream.ChatRequest {
	return upstream.ChatRequest{Model: "m", Stream: true, MaxTokens: &n, Messages: []upstream.Message{{Role: "user", Content: "hi"}}}
}

func noSleep(int) time.Duration { return 0 }

func newBudget() *retry.Budget { return retry.NewBudget(0.2, 3, 10*time.Second, nil) }

func TestRetriesBeforeFirstByteOnly(t *testing.T) {
	// A is heavily weighted so it is tried first.
	t.Run("mid-stream drop is not retried", func(t *testing.T) {
		a := startProvider(t, fakeprovider.Options{DropAfterK: 3})
		b := startProvider(t, fakeprovider.Options{})
		p := newProxy([]config.Deployment{dep("a", a, 1_000_000), dep("b", b, 1)}, newBudget(), proxy.Options{Sleep: noSleep})
		out := p.Serve(context.Background(), req(10), &sink{})
		if out.Err == nil || out.Attempts != 1 || len(out.Deployments) != 1 || out.Deployments[0] != "a" {
			t.Fatalf("out = %+v", out)
		}
		if out.Flushed != 3 {
			t.Fatalf("flushed %d, want 3", out.Flushed)
		}
		if got := b.fp.Stats().Requests; got != 0 {
			t.Fatalf("B received %d requests", got)
		}
	})
	t.Run("503 before first byte is retried on B", func(t *testing.T) {
		a := startProvider(t, fakeprovider.Options{Rate5xx: 1})
		b := startProvider(t, fakeprovider.Options{})
		p := newProxy([]config.Deployment{dep("a", a, 1_000_000), dep("b", b, 1)}, newBudget(), proxy.Options{Sleep: noSleep})
		s := &sink{}
		out := p.Serve(context.Background(), req(10), s)
		if out.Err != nil || out.Attempts != 2 {
			t.Fatalf("out = %+v", out)
		}
		if len(out.Deployments) != 2 || out.Deployments[0] != "a" || out.Deployments[1] != "b" {
			t.Fatalf("deployments = %v", out.Deployments)
		}
		if out.Flushed == 0 || s.n != out.Flushed {
			t.Fatalf("flushed %d sink %d", out.Flushed, s.n)
		}
	})
}

func TestRetryStopsWhenAllTried(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{Rate5xx: 1})
	b := startProvider(t, fakeprovider.Options{Rate5xx: 1})
	p := newProxy([]config.Deployment{dep("a", a, 1), dep("b", b, 1)}, newBudget(), proxy.Options{Sleep: noSleep})
	out := p.Serve(context.Background(), req(5), &sink{})
	if out.Err == nil || out.Attempts != 2 || out.ErrKind != upstream.KindServer {
		t.Fatalf("out = %+v", out)
	}
	if out.Deployments[0] == out.Deployments[1] {
		t.Fatalf("same deployment retried: %v", out.Deployments)
	}
}

func TestNoRetryWithoutBudgetOrOnClientError(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{Rate5xx: 1})
	b := startProvider(t, fakeprovider.Options{})
	ds := []config.Deployment{dep("a", a, 1_000_000), dep("b", b, 1)}

	out := newProxy(ds, nil, proxy.Options{}).Serve(context.Background(), req(5), &sink{})
	if out.Err == nil || out.Attempts != 1 {
		t.Fatalf("nil budget: %+v", out)
	}

	// A budget with zero ratio and zero floor denies the retry.
	zero := retry.NewBudget(0, 0, 10*time.Second, nil)
	out = newProxy(ds, zero, proxy.Options{Sleep: noSleep}).Serve(context.Background(), req(5), &sink{})
	if out.Err == nil || out.Attempts != 1 {
		t.Fatalf("exhausted budget: %+v", out)
	}

	// A 400 from the provider is the request's fault: not retried.
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"type":"invalid","message":"no"}}`, http.StatusBadRequest)
	}))
	defer bad.Close()
	ds2 := []config.Deployment{dep("a", provider{url: bad.URL}, 1_000_000), dep("b", b, 1)}
	out = newProxy(ds2, newBudget(), proxy.Options{Sleep: noSleep}).Serve(context.Background(), req(5), &sink{})
	if out.ErrKind != upstream.KindClient || out.Attempts != 1 {
		t.Fatalf("client error: %+v", out)
	}
}

// TestUpstreamAuthFailureFailsOver: a 401 from a deployment is the gateway's
// credential problem, not the request's, so the request is retried on
// another deployment and the breaker hears a failure.
func TestUpstreamAuthFailureFailsOver(t *testing.T) {
	denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"message":"Incorrect API key provided"}}`, http.StatusUnauthorized)
	}))
	defer denied.Close()
	b := startProvider(t, fakeprovider.Options{})
	ds := []config.Deployment{dep("a", provider{url: denied.URL}, 1_000_000), dep("b", b, 1)}
	out := newProxy(ds, newBudget(), proxy.Options{Sleep: noSleep}).Serve(context.Background(), req(5), &sink{})
	if out.Err != nil || out.Attempts != 2 || len(out.Deployments) != 2 || out.Deployments[1] != "b" {
		t.Fatalf("out = %+v", out)
	}
}

func TestRetryBackoffHonorsCancel(t *testing.T) {
	a := startProvider(t, fakeprovider.Options{Rate5xx: 1})
	b := startProvider(t, fakeprovider.Options{})
	var slept atomic.Int32
	p := newProxy([]config.Deployment{dep("a", a, 1_000_000), dep("b", b, 1)}, newBudget(),
		proxy.Options{Sleep: func(i int) time.Duration { slept.Add(1); return time.Minute }})
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	out := p.Serve(ctx, req(5), &sink{})
	if time.Since(start) > 3*time.Second {
		t.Fatal("backoff did not observe ctx")
	}
	if out.ErrKind != upstream.KindCanceled || out.Attempts != 1 || slept.Load() != 1 {
		t.Fatalf("out = %+v slept=%d", out, slept.Load())
	}
}

func TestEveryAttemptReports(t *testing.T) {
	// Both attempts fail with 503; each deployment's breaker must have heard it.
	a := startProvider(t, fakeprovider.Options{Rate5xx: 1})
	b := startProvider(t, fakeprovider.Options{Rate5xx: 1})
	rt := newRouter([]config.Deployment{dep("a", a, 1), dep("b", b, 1)})
	p := proxy.New(proxy.Deps{Client: upstream.NewClient(&http.Client{}, time.Second, time.Second), Router: rt, Retry: newBudget()},
		proxy.Options{Sleep: noSleep})
	out := p.Serve(context.Background(), req(5), &sink{})
	if out.Attempts != 2 {
		t.Fatalf("out = %+v", out)
	}
	for _, s := range rt.Snapshot() {
		if s.Breaker.Requests != 1 {
			t.Fatalf("%s breaker saw %d requests, want 1", s.Name, s.Breaker.Requests)
		}
	}
}
