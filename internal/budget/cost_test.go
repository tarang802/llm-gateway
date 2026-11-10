package budget_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/sse"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func TestCostCeil(t *testing.T) {
	cases := []struct {
		name          string
		in, out       int
		priceIn, pOut int64
		want          int64
	}{
		{"one token at price 1 rounds up to 1", 1, 0, 1, 0, 1},
		{"1000 tokens at price 150", 1000, 0, 150, 0, 150},
		{"each term rounds up separately", 1, 1, 1, 1, 2},
		{"exact multiples do not round", 2000, 1000, 150, 600, 300 + 600},
		{"1001 tokens at price 150 is 150.15 -> 151", 1001, 0, 150, 0, 151},
		{"zero", 0, 0, 150, 600, 0},
	}
	for _, c := range cases {
		d := config.Deployment{PriceIn: c.priceIn, PriceOut: c.pOut}
		if got := budget.MaxCost(d, c.in, c.out); got != c.want {
			t.Errorf("%s: MaxCost = %d, want %d", c.name, got, c.want)
		}
		if got := budget.Actual(d, upstream.Usage{PromptTokens: c.in, CompletionTokens: c.out}); got != c.want {
			t.Errorf("%s: Actual = %d, want %d", c.name, got, c.want)
		}
	}
}

func ip(n int) *int { return &n }

func TestClamp(t *testing.T) {
	cases := []struct {
		name       string
		requested  *int
		maxContext int
		input      int
		want       int
		err        error
	}{
		{"omitted -> rest of context", nil, 1000, 10, 990, nil},
		{"below the limit is kept", ip(50), 1000, 10, 50, nil},
		{"above the limit is clamped", ip(5000), 1000, 10, 990, nil},
		{"exactly the limit", ip(990), 1000, 10, 990, nil},
		{"zero is rejected", ip(0), 1000, 10, 0, budget.ErrBadMaxTokens},
		{"negative is rejected", ip(-3), 1000, 10, 0, budget.ErrBadMaxTokens},
		{"prompt fills the context", nil, 1000, 1000, 0, budget.ErrPromptTooLong},
		{"prompt exceeds the context", ip(5), 1000, 1200, 0, budget.ErrPromptTooLong},
		{"prompt too long wins over bad max_tokens", ip(0), 10, 10, 0, budget.ErrPromptTooLong},
		{"one token of room", nil, 11, 10, 1, nil},
	}
	for _, c := range cases {
		got, err := budget.ClampMaxTokens(c.requested, c.maxContext, c.input)
		if !errors.Is(err, c.err) || (c.err == nil && got != c.want) {
			t.Errorf("%s: got (%d, %v), want (%d, %v)", c.name, got, err, c.want, c.err)
		}
	}
}

func TestEstimateInputTokens(t *testing.T) {
	msgs := []upstream.Message{{Role: "system", Content: "abc"}, {Role: "user", Content: "日本語"}}
	// 3 bytes + 9 bytes + 8 per message.
	if got := budget.EstimateInputTokens(msgs); got != 3+9+16 {
		t.Fatalf("estimate = %d, want 28", got)
	}
}

// fakePromptTokens asks the fake provider how many prompt tokens it reports
// for msgs.
func fakePromptTokens(t *testing.T, msgs []upstream.Message) int {
	t.Helper()
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{}))
	defer srv.Close()
	body, _ := json.Marshal(map[string]any{"model": "m", "stream": true, "messages": msgs, "max_tokens": 1})
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	rd := sse.NewReader(resp.Body, 1<<20)
	for {
		ev, err := rd.Next()
		if err != nil {
			t.Fatalf("no usage frame: %v", err)
		}
		var c struct {
			Usage *struct {
				PromptTokens int `json:"prompt_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(ev.Data, &c) == nil && c.Usage != nil {
			return c.Usage.PromptTokens
		}
	}
}

func TestEstimateUpperBound(t *testing.T) {
	for _, content := range []string{"hello, world: a plain ASCII prompt", "日本語", strings.Repeat("x", 4001)} {
		msgs := []upstream.Message{{Role: "user", Content: content}}
		est, real := budget.EstimateInputTokens(msgs), fakePromptTokens(t, msgs)
		if est < real {
			t.Errorf("%q: estimate %d < provider prompt_tokens %d", content, est, real)
		}
	}
}

func TestActualClampsUsage(t *testing.T) {
	d := config.Deployment{PriceIn: 1000, PriceOut: 2000, MaxContext: 100}
	if got := budget.Actual(d, upstream.Usage{PromptTokens: -50, CompletionTokens: -1 << 40}); got != 0 {
		t.Fatalf("negative usage: Actual = %d, want 0", got)
	}
	// Absurd counts are capped at the context size, so they cannot overflow.
	if got := budget.Actual(d, upstream.Usage{PromptTokens: 1 << 62, CompletionTokens: 1 << 62}); got != 100*1+100*2 {
		t.Fatalf("huge usage: Actual = %d, want %d", got, 300)
	}
	if got := budget.Actual(d, upstream.Usage{PromptTokens: 10, CompletionTokens: 20}); got != 10+40 {
		t.Fatalf("normal usage: Actual = %d, want 50", got)
	}
}
