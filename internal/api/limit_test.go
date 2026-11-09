package api_test

import (
	"context"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/limiter"
	"github.com/tarang802/llm-gateway/internal/router"
)

type limitCall struct {
	tenant     string
	rpm, burst int
}

type fakeLimiter struct {
	mu    sync.Mutex
	calls []limitCall
	dec   limiter.Decision
	err   error
}

func (f *fakeLimiter) Allow(_ context.Context, tenant string, rpm, burst int) (limiter.Decision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, limitCall{tenant, rpm, burst})
	return f.dec, f.err
}

func limitedGateway(t *testing.T, l *fakeLimiter) *httptest.Server {
	t.Helper()
	rt := router.New(nil, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	gw := httptest.NewServer(api.NewServer(api.Deps{Router: rt, Auth: stubAuth{}, Limiter: l}))
	t.Cleanup(gw.Close)
	return gw
}

func TestLimiterDenied429(t *testing.T) {
	l := &fakeLimiter{dec: limiter.Decision{Allowed: false, RetryAfter: 1500 * time.Millisecond}}
	gw := limitedGateway(t, l)
	resp, err := postKey(gw.URL, streamBody)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 429 || errType(t, resp) != "rate_limited" {
		t.Fatalf("status %d, want 429 rate_limited", resp.StatusCode)
	}
	if got := resp.Header.Get("Retry-After"); got != "2" {
		t.Fatalf("Retry-After = %q, want 2 (ceil of 1.5s)", got)
	}
	if len(l.calls) != 1 || l.calls[0] != (limitCall{"t1", 1000, 1000}) {
		t.Fatalf("limiter calls = %+v, want one for t1 with rpm=burst=1000", l.calls)
	}
}

func TestLimiterRetryAfterMinimumOne(t *testing.T) {
	l := &fakeLimiter{dec: limiter.Decision{Allowed: false, RetryAfter: 10 * time.Millisecond}}
	gw := limitedGateway(t, l)
	resp, err := postKey(gw.URL, streamBody)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
}

func TestLimiterUnavailable503(t *testing.T) {
	l := &fakeLimiter{err: limiter.ErrUnavailable}
	gw := limitedGateway(t, l)
	resp, err := postKey(gw.URL, streamBody)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || errType(t, resp) != "limiter_unavailable" {
		t.Fatalf("status %d, want 503 limiter_unavailable", resp.StatusCode)
	}
}

func TestLimiterAllowedPassesThroughAndAuthFirst(t *testing.T) {
	l := &fakeLimiter{dec: limiter.Decision{Allowed: true}}
	gw := limitedGateway(t, l)
	// Invalid body: reaches validation (400) only if the limiter admitted.
	resp, err := postKey(gw.URL, "not json")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Fatalf("status %d, want 400 after admission", resp.StatusCode)
	}
	resp, err = postAuth(gw.URL, streamBody, "Bearer wrong")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatalf("status %d, want 401", resp.StatusCode)
	}
	if len(l.calls) != 1 {
		t.Fatalf("limiter called %d times, want 1 (unauthenticated requests must not consume tokens)", len(l.calls))
	}
}
