package upstream_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/sse"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func dep(url string) config.Deployment {
	return config.Deployment{Name: "d1", BaseURL: url + "/", UpstreamModel: "up-model"}
}

func req(n int) upstream.ChatRequest {
	return upstream.ChatRequest{
		Model:     "gw-model",
		Messages:  []upstream.Message{{Role: "user", Content: "hello"}},
		Stream:    true,
		MaxTokens: &n,
	}
}

func newClient(firstByte, idle time.Duration) *upstream.Client {
	return upstream.NewClient(&http.Client{}, firstByte, idle)
}

func TestStreamOK(t *testing.T) {
	p := fakeprovider.New(fakeprovider.Options{})
	srv := httptest.NewServer(p)
	defer srv.Close()

	s, err := newClient(2*time.Second, 2*time.Second).Stream(context.Background(), dep(srv.URL), req(5))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var text strings.Builder
	var usage *upstream.Usage
	for {
		c, err := s.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Data) == 0 {
			t.Fatal("empty Data")
		}
		text.WriteString(c.Text)
		if c.Usage != nil {
			usage = c.Usage
		}
	}
	if want := "tok0001 tok0002 tok0003 tok0004 tok0005 "; text.String() != want {
		t.Fatalf("text = %q, want %q", text.String(), want)
	}
	if usage == nil || usage.CompletionTokens != 5 || usage.PromptTokens == 0 {
		t.Fatalf("usage = %+v", usage)
	}
	if _, err := s.Next(); err != io.EOF {
		t.Fatalf("after EOF got %v", err)
	}
	s.Close()
	s.Close()
}

func TestRequestShape(t *testing.T) {
	var body, accept, path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		body, accept, path = string(b), r.Header.Get("Accept"), r.URL.Path
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()
	r := req(3)
	r.Stream = false
	s, err := newClient(time.Second, time.Second).Stream(context.Background(), dep(srv.URL), r)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Next(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
	if path != "/v1/chat/completions" || accept != "text/event-stream" {
		t.Fatalf("path=%q accept=%q", path, accept)
	}
	for _, w := range []string{`"model":"up-model"`, `"stream":true`, `"stream_options":{"include_usage":true}`, `"role":"user"`, `"max_tokens":3`} {
		if !strings.Contains(body, w) {
			t.Errorf("body %s missing %s", body, w)
		}
	}
}

func TestStatus429(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Rate429: 1, RetryAfter: 2 * time.Second}))
	defer srv.Close()
	_, err := newClient(time.Second, time.Second).Stream(context.Background(), dep(srv.URL), req(5))
	var se *upstream.StatusError
	if !errors.As(err, &se) {
		t.Fatalf("want StatusError, got %v", err)
	}
	if se.Code != 429 || se.RetryAfter != 2*time.Second {
		t.Fatalf("got %+v", se)
	}
	if !strings.Contains(err.Error(), "429") {
		t.Fatalf("message lacks code: %v", err)
	}
	if k := upstream.Classify(err); k != upstream.KindRateLimited {
		t.Fatalf("kind = %v", k)
	}
}

func TestStatusClassification(t *testing.T) {
	for code, want := range map[int]upstream.Kind{500: upstream.KindServer, 503: upstream.KindServer, 400: upstream.KindClient, 404: upstream.KindClient, 401: upstream.KindAuth, 403: upstream.KindAuth} {
		code := code
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "nope", code)
		}))
		_, err := newClient(time.Second, time.Second).Stream(context.Background(), dep(srv.URL), req(1))
		srv.Close()
		var se *upstream.StatusError
		if !errors.As(err, &se) || se.Code != code || se.RetryAfter != 0 {
			t.Fatalf("code %d: got %v", code, err)
		}
		if k := upstream.Classify(err); k != want {
			t.Fatalf("code %d: kind %v want %v", code, k, want)
		}
	}
}

func TestFirstByteTimeout(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Latency: 500 * time.Millisecond}))
	defer srv.Close()
	start := time.Now()
	_, err := newClient(50*time.Millisecond, time.Second).Stream(context.Background(), dep(srv.URL), req(5))
	if !errors.Is(err, upstream.ErrFirstByteTimeout) {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > 400*time.Millisecond {
		t.Fatalf("took %v", time.Since(start))
	}
	if k := upstream.Classify(err); k != upstream.KindTimeout {
		t.Fatalf("kind = %v", k)
	}
}

func TestIdleTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"a"}}]}`+"\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-time.After(3 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	s, err := newClient(time.Second, 100*time.Millisecond).Stream(context.Background(), dep(srv.URL), req(5))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := s.Next()
	if err != nil || c.Text != "a" {
		t.Fatalf("first: %+v %v", c, err)
	}
	start := time.Now()
	_, err = s.Next()
	if !errors.Is(err, upstream.ErrIdleTimeout) {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("took %v", time.Since(start))
	}
	if k := upstream.Classify(err); k != upstream.KindTimeout {
		t.Fatalf("kind = %v", k)
	}
}

func TestSlowConsumerNotIdle(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{}))
	defer srv.Close()
	s, err := newClient(time.Second, 100*time.Millisecond).Stream(context.Background(), dep(srv.URL), req(3))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	time.Sleep(300 * time.Millisecond)
	for {
		_, err := s.Next()
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func drain(s *upstream.Stream) error {
	for {
		if _, err := s.Next(); err != nil {
			return err
		}
	}
}

func TestDropped(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{DropAfterK: 2}))
	defer srv.Close()
	s, err := newClient(time.Second, time.Second).Stream(context.Background(), dep(srv.URL), req(5))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = drain(s)
	if !errors.Is(err, upstream.ErrDropped) {
		t.Fatalf("got %v", err)
	}
	if k := upstream.Classify(err); k != upstream.KindDropped {
		t.Fatalf("kind = %v", k)
	}
}

func TestCleanEndWithoutDoneIsDropped(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"a"}}]}`+"\n\n")
	}))
	defer srv.Close()
	s, err := newClient(time.Second, time.Second).Stream(context.Background(), dep(srv.URL), req(5))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := drain(s); !errors.Is(err, upstream.ErrDropped) {
		t.Fatalf("got %v", err)
	}
}

func TestMalformed(t *testing.T) {
	srv := httptest.NewServer(fakeprovider.New(fakeprovider.Options{Garble: true}))
	defer srv.Close()
	s, err := newClient(time.Second, time.Second).Stream(context.Background(), dep(srv.URL), req(5))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = drain(s)
	if !errors.Is(err, sse.ErrMalformed) {
		t.Fatalf("got %v", err)
	}
	if k := upstream.Classify(err); k != upstream.KindMalformed {
		t.Fatalf("kind = %v", k)
	}
}

func TestBadJSONIsMalformed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {not json\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()
	s, err := newClient(time.Second, time.Second).Stream(context.Background(), dep(srv.URL), req(5))
	if err == nil {
		defer s.Close()
		err = drain(s)
	}
	if !errors.Is(err, sse.ErrMalformed) {
		t.Fatalf("got %v", err)
	}
}

func TestCancelPropagates(t *testing.T) {
	p := fakeprovider.New(fakeprovider.Options{TokensPerSec: 50})
	srv := httptest.NewServer(p)
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, err := newClient(time.Second, time.Second).Stream(ctx, dep(srv.URL), req(100))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Next(); err != nil {
		t.Fatal(err)
	}
	cancelAt := time.Now()
	cancel()
	_, err = s.Next()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if d := time.Since(cancelAt); d > 100*time.Millisecond {
		t.Fatalf("Next took %v", d)
	}
	if k := upstream.Classify(err); k != upstream.KindCanceled {
		t.Fatalf("kind = %v", k)
	}
	deadline := time.Now().Add(100 * time.Millisecond)
	var st fakeprovider.Stats
	for time.Now().Before(deadline) {
		if st = p.Stats(); !st.LastCancelAt.IsZero() {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if st.LastCancelAt.IsZero() {
		t.Fatal("provider never observed cancel within 100ms")
	}
	if st.Completed != 0 {
		t.Fatalf("Completed = %d", st.Completed)
	}
}

func TestTransportErrorIsServer(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	_, err := newClient(time.Second, time.Second).Stream(context.Background(), dep(url), req(1))
	if err == nil {
		t.Fatal("want error")
	}
	if k := upstream.Classify(err); k != upstream.KindServer {
		t.Fatalf("kind = %v (%v)", k, err)
	}
}

func TestClassifyContext(t *testing.T) {
	if upstream.Classify(context.Canceled) != upstream.KindCanceled || upstream.Classify(context.DeadlineExceeded) != upstream.KindCanceled {
		t.Fatal("context errors should classify as canceled")
	}
}

func TestAuthorizationHeader(t *testing.T) {
	got := make(chan string, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Get("Authorization")
		fakeprovider.New(fakeprovider.Options{}).ServeHTTP(w, r)
	}))
	defer srv.Close()

	d := dep(srv.URL)
	d.APIKey = config.Secret("sk-test-123")
	s, err := newClient(2*time.Second, 2*time.Second).Stream(context.Background(), d, req(1))
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if h := <-got; h != "Bearer sk-test-123" {
		t.Fatalf("Authorization = %q, want Bearer sk-test-123", h)
	}

	s, err = newClient(2*time.Second, 2*time.Second).Stream(context.Background(), dep(srv.URL), req(1))
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if h := <-got; h != "" {
		t.Fatalf("Authorization = %q without a key, want none", h)
	}
}
