package fakeprovider_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/sse"
)

type msg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type reqBody struct {
	Model     string `json:"model"`
	Messages  []msg  `json:"messages"`
	Stream    bool   `json:"stream"`
	MaxTokens int    `json:"max_tokens,omitempty"`
}

type usageT struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type chunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *usageT `json:"usage"`
}

func post(t *testing.T, ctx context.Context, url string, b reqBody) (*http.Response, error) {
	t.Helper()
	raw, _ := json.Marshal(b)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/chat/completions", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	return http.DefaultClient.Do(req)
}

func basic(n int) reqBody {
	return reqBody{Model: "m", Stream: true, MaxTokens: n, Messages: []msg{{Role: "user", Content: "hello there"}}}
}

// readAll returns content texts, usage, whether [DONE] was seen, and the terminal error.
func readAll(t *testing.T, r io.Reader) (texts []string, usage *usageT, done bool, err error) {
	t.Helper()
	sr := sse.NewReader(r, 1<<20)
	for {
		ev, e := sr.Next()
		if e != nil {
			return texts, usage, done, e
		}
		if string(ev.Data) == "[DONE]" {
			return texts, usage, true, nil
		}
		var c chunk
		if e := json.Unmarshal(ev.Data, &c); e != nil {
			t.Fatalf("bad json %q: %v", ev.Data, e)
		}
		if c.Usage != nil {
			usage = c.Usage
		}
		for _, ch := range c.Choices {
			if ch.Delta.Content != "" {
				texts = append(texts, ch.Delta.Content)
			}
		}
	}
}

func TestStreamsNumberedTokens(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Seed: 1}))
	defer srv.Close()
	resp, err := post(t, context.Background(), srv.URL, basic(5))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	texts, usage, done, err := readAll(t, resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"tok0001 ", "tok0002 ", "tok0003 ", "tok0004 ", "tok0005 "}
	if strings.Join(texts, "|") != strings.Join(want, "|") {
		t.Fatalf("texts = %q", texts)
	}
	if usage == nil || usage.CompletionTokens != 5 || usage.PromptTokens != 3 || usage.TotalTokens != 8 {
		t.Fatalf("usage = %+v", usage)
	}
	if !done {
		t.Fatal("no [DONE]")
	}
}

func TestDefaultMaxTokens(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{}))
	defer srv.Close()
	resp, err := post(t, context.Background(), srv.URL, basic(0))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	texts, _, _, _ := readAll(t, resp.Body)
	if len(texts) != 16 {
		t.Fatalf("got %d tokens", len(texts))
	}
}

func TestNonStreamingRejected(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{}))
	defer srv.Close()
	b := basic(3)
	b.Stream = false
	resp, err := post(t, context.Background(), srv.URL, b)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestDropAfterK(t *testing.T) {
	p := fakeprovider.New(fakeprovider.Options{DropAfterK: 3})
	srv := httptest.NewServer(p)
	defer srv.Close()
	resp, err := post(t, context.Background(), srv.URL, basic(10))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	texts, _, done, err := readAll(t, resp.Body)
	if done || err == nil {
		t.Fatalf("expected truncated stream, done=%v err=%v", done, err)
	}
	if len(texts) != 3 {
		t.Fatalf("got %d chunks: %q", len(texts), texts)
	}
	if s := p.Stats(); s.Dropped != 1 || s.Completed != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestRate429(t *testing.T) {
	p := fakeprovider.New(fakeprovider.Options{Rate429: 1, RetryAfter: 2 * time.Second})
	srv := httptest.NewServer(p)
	defer srv.Close()
	resp, err := post(t, context.Background(), srv.URL, basic(3))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") != "2" {
		t.Fatalf("status %d retry-after %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

func TestRate5xx(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Rate5xx: 1}))
	defer srv.Close()
	resp, err := post(t, context.Background(), srv.URL, basic(3))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestSeedDeterministicFaults(t *testing.T) {
	run := func() []int {
		srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Seed: 42, Rate5xx: 0.5}))
		defer srv.Close()
		var out []int
		for i := 0; i < 20; i++ {
			resp, err := post(t, context.Background(), srv.URL, basic(1))
			if err != nil {
				t.Fatal(err)
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			out = append(out, resp.StatusCode)
		}
		return out
	}
	a, b := run(), run()
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("not deterministic: %v vs %v", a, b)
		}
	}
}

func TestGarble(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Garble: true}))
	defer srv.Close()
	resp, err := post(t, context.Background(), srv.URL, basic(4))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _, _, err = readAll(t, resp.Body)
	if !errors.Is(err, sse.ErrMalformed) {
		t.Fatalf("err = %v", err)
	}
}

func TestEmpty(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Empty: true}))
	defer srv.Close()
	resp, err := post(t, context.Background(), srv.URL, basic(4))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	texts, usage, done, err := readAll(t, resp.Body)
	if err != nil || !done || len(texts) != 0 || usage == nil || usage.CompletionTokens != 0 {
		t.Fatalf("texts=%q usage=%+v done=%v err=%v", texts, usage, done, err)
	}
}

func TestContinuesNumbering(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{}))
	defer srv.Close()
	b := basic(2)
	b.Messages = append(b.Messages, msg{Role: "assistant", Content: "tok0001 tok0002 "})
	resp, err := post(t, context.Background(), srv.URL, b)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	texts, _, _, _ := readAll(t, resp.Body)
	if len(texts) != 2 || texts[0] != "tok0003 " || texts[1] != "tok0004 " {
		t.Fatalf("texts = %q", texts)
	}
}

func continuation(t *testing.T, o fakeprovider.Options, prefix string, n int) []string {
	t.Helper()
	srv := httptest.NewServer(fakeprovider.New(o))
	defer srv.Close()
	b := basic(n)
	b.Messages = append(b.Messages, msg{Role: "assistant", Content: prefix})
	resp, err := post(t, context.Background(), srv.URL, b)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	texts, usage, done, err := readAll(t, resp.Body)
	if err != nil || !done {
		t.Fatalf("done=%v err=%v", done, err)
	}
	if usage == nil || usage.CompletionTokens != n {
		t.Fatalf("usage %+v, want %d completion tokens", usage, n)
	}
	return texts
}

func TestContinueOverlap(t *testing.T) {
	got := continuation(t, fakeprovider.Options{ContinueOverlap: 2}, "tok0001 tok0002 tok0003 ", 3)
	if strings.Join(got, "") != "tok0002 tok0003 tok0004 " {
		t.Fatalf("texts = %q, want the last 2 prefix tokens re-emitted first", got)
	}
	// Overlap larger than the prefix starts from the beginning.
	got = continuation(t, fakeprovider.Options{ContinueOverlap: 5}, "tok0001 ", 2)
	if strings.Join(got, "") != "tok0001 tok0002 " {
		t.Fatalf("texts = %q", got)
	}
	// Without a prefix, the option does nothing.
	got = continuation(t, fakeprovider.Options{ContinueOverlap: 2}, "", 2)
	if strings.Join(got, "") != "tok0001 tok0002 " {
		t.Fatalf("texts = %q", got)
	}
}

func TestRestartNumbering(t *testing.T) {
	got := continuation(t, fakeprovider.Options{RestartNumbering: true}, "tok0001 tok0002 tok0003 ", 4)
	if strings.Join(got, "") != "tok0001 tok0002 tok0003 tok0004 " {
		t.Fatalf("texts = %q, want numbering restarted at tok0001", got)
	}
	// RestartNumbering wins over ContinueOverlap.
	got = continuation(t, fakeprovider.Options{RestartNumbering: true, ContinueOverlap: 1}, "tok0001 tok0002 ", 1)
	if strings.Join(got, "") != "tok0001 " {
		t.Fatalf("texts = %q", got)
	}
}

func TestLatencyDelaysResponse(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Latency: 150 * time.Millisecond}))
	defer srv.Close()
	start := time.Now()
	resp, err := post(t, context.Background(), srv.URL, basic(1))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if d := time.Since(start); d < 140*time.Millisecond {
		t.Fatalf("headers after %v", d)
	}
}

func TestSetOptionsAtRuntime(t *testing.T) {
	p := fakeprovider.New(fakeprovider.Options{})
	srv := httptest.NewServer(p)
	defer srv.Close()
	p.SetOptions(fakeprovider.Options{Rate5xx: 1})
	resp, err := post(t, context.Background(), srv.URL, basic(1))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestCountsTokensAfterCancel(t *testing.T) {
	p := fakeprovider.New(fakeprovider.Options{TokensPerSec: 50})
	srv := httptest.NewServer(p)
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resp, err := post(t, ctx, srv.URL, basic(100))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sr := sse.NewReader(resp.Body, 1<<20)
	for i := 0; i < 2; i++ {
		if _, err := sr.Next(); err != nil {
			t.Fatal(err)
		}
	}
	cancel()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !p.Stats().LastCancelAt.IsZero() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	s := p.Stats()
	if s.LastCancelAt.IsZero() {
		t.Fatal("cancel not observed")
	}
	if s.TokensAfterCancel > 1 {
		t.Fatalf("TokensAfterCancel = %d", s.TokensAfterCancel)
	}
	if s.Completed != 0 {
		t.Fatalf("completed %d", s.Completed)
	}
}
