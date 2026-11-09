package router_test

import (
	"errors"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/router"
)

func dep(name, model string, w int) config.Deployment {
	return config.Deployment{Name: name, Model: model, Weight: w}
}

func newRouter(ds []config.Deployment, p router.Policy) *router.Router {
	return router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, nil) },
		rand.New(rand.NewSource(1)), p)
}

func TestWeightedDistribution(t *testing.T) {
	r := newRouter([]config.Deployment{dep("a", "m", 1), dep("b", "m", 3)}, router.Weighted)
	const n = 40000
	b := 0
	for i := 0; i < n; i++ {
		d, report, err := r.Pick("m", nil)
		if err != nil {
			t.Fatal(err)
		}
		report(breaker.Success, 0)
		if d.Name == "b" {
			b++
		}
	}
	share := float64(b) / n
	if math.Abs(share-0.75) > 0.02 {
		t.Fatalf("share of b = %.4f, want 0.75 +/- 0.02", share)
	}
}

func TestSkipsOpenBreaker(t *testing.T) {
	r := newRouter([]config.Deployment{dep("a", "m", 1), dep("b", "m", 1)}, router.Weighted)
	// Open A with a rate limit.
	for {
		d, report, err := r.Pick("m", nil)
		if err != nil {
			t.Fatal(err)
		}
		if d.Name == "a" {
			report(breaker.RateLimited, time.Minute)
			break
		}
		report(breaker.Success, 0)
	}
	for i := 0; i < 200; i++ {
		d, report, err := r.Pick("m", nil)
		if err != nil {
			t.Fatal(err)
		}
		report(breaker.Success, 0)
		if d.Name != "b" {
			t.Fatalf("picked %q while its breaker is open", d.Name)
		}
	}
}

func TestAllOpenIsNoHealthy(t *testing.T) {
	r := newRouter([]config.Deployment{dep("a", "m", 1)}, router.Weighted)
	_, report, err := r.Pick("m", nil)
	if err != nil {
		t.Fatal(err)
	}
	report(breaker.RateLimited, time.Minute)
	if _, _, err := r.Pick("m", nil); !errors.Is(err, router.ErrNoHealthy) {
		t.Fatalf("err = %v, want ErrNoHealthy", err)
	}
}

func TestExclude(t *testing.T) {
	r := newRouter([]config.Deployment{dep("a", "m", 1), dep("b", "m", 1)}, router.Weighted)
	for i := 0; i < 100; i++ {
		d, report, err := r.Pick("m", map[string]bool{"a": true})
		if err != nil {
			t.Fatal(err)
		}
		report(breaker.Success, 0)
		if d.Name != "b" {
			t.Fatalf("picked excluded deployment %q", d.Name)
		}
	}
	if _, _, err := r.Pick("m", map[string]bool{"a": true, "b": true}); !errors.Is(err, router.ErrNoHealthy) {
		t.Fatalf("all excluded: err = %v, want ErrNoHealthy", err)
	}
}

func TestUnknownModel(t *testing.T) {
	r := newRouter([]config.Deployment{dep("a", "m", 1)}, router.Weighted)
	if _, _, err := r.Pick("nope", nil); !errors.Is(err, router.ErrUnknownModel) {
		t.Fatalf("err = %v, want ErrUnknownModel", err)
	}
}

func TestEWMAPicksFastest(t *testing.T) {
	r := newRouter([]config.Deployment{dep("slow", "m", 1), dep("fast", "m", 1)}, router.EWMA)
	// Unsampled deployments are tried first.
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		d, report, err := r.Pick("m", nil)
		if err != nil {
			t.Fatal(err)
		}
		seen[d.Name] = true
		if d.Name == "slow" {
			r.ObserveTTFT("slow", 300*time.Millisecond)
		} else {
			r.ObserveTTFT("fast", 20*time.Millisecond)
		}
		report(breaker.Success, 0)
	}
	if len(seen) != 2 {
		t.Fatalf("expected both unsampled deployments to be tried, saw %v", seen)
	}
	for i := 0; i < 50; i++ {
		d, report, err := r.Pick("m", nil)
		if err != nil {
			t.Fatal(err)
		}
		report(breaker.Success, 0)
		if d.Name != "fast" {
			t.Fatalf("picked %q, want fast", d.Name)
		}
	}
}

func TestObserveTTFTEWMA(t *testing.T) {
	r := newRouter([]config.Deployment{dep("a", "m", 1)}, router.EWMA)
	r.ObserveTTFT("a", 100*time.Millisecond)
	if got := r.Snapshot()[0].EWMATTFTms; math.Abs(got-100) > 1e-6 {
		t.Fatalf("first sample = %v, want 100", got)
	}
	r.ObserveTTFT("a", 200*time.Millisecond)
	if got := r.Snapshot()[0].EWMATTFTms; math.Abs(got-120) > 1e-6 {
		t.Fatalf("after second sample = %v, want 120", got)
	}
}

func TestCandidatesAndSnapshot(t *testing.T) {
	r := newRouter([]config.Deployment{dep("a", "m", 1), dep("b", "x", 2)}, router.Weighted)
	if c := r.Candidates("m"); len(c) != 1 || c[0].Name != "a" {
		t.Fatalf("candidates = %+v", c)
	}
	s := r.Snapshot()
	if len(s) != 2 || s[1].Name != "b" || s[1].Weight != 2 || s[1].Breaker.State != "closed" {
		t.Fatalf("snapshot = %+v", s)
	}
}
