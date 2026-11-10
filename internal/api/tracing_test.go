package api_test

import (
	"bufio"
	"context"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// tracedGateway serves ds behind a gateway whose chat and attempt spans go to
// the returned recorder. Retries are on and never sleep.
func tracedGateway(t *testing.T, ds []config.Deployment) (*httptest.Server, *tracetest.SpanRecorder) {
	t.Helper()
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	tracer := tp.Tracer("test")
	rt := router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	p := proxy.New(proxy.Deps{
		Client: upstream.NewClient(&http.Client{}, 2*time.Second, 2*time.Second),
		Router: rt,
		Retry:  retry.NewBudget(0.2, 3, 10*time.Second, nil),
		Tracer: tracer,
	}, proxy.Options{Sleep: func(int) time.Duration { return 0 }})
	gw := httptest.NewServer(api.NewServer(api.Deps{Proxy: p, Router: rt, WriteTimeout: 5 * time.Second, Auth: stubAuth{}, Tracer: tracer}))
	t.Cleanup(gw.Close)
	return gw, sr
}

func startFake(t *testing.T, o fakeprovider.Options) (*fakeprovider.Provider, string) {
	t.Helper()
	fp := fakeprovider.New(o)
	srv := httptest.NewServer(fp)
	t.Cleanup(srv.Close)
	return fp, srv.URL
}

func attr(s sdktrace.ReadOnlySpan, k attribute.Key) (attribute.Value, bool) {
	for _, kv := range s.Attributes() {
		if kv.Key == k {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

func spansNamed(spans []sdktrace.ReadOnlySpan, name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range spans {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// TestSpansRecorded: a 503 before the first byte, retried successfully, gives
// one chat span and two attempt spans, all ended and parented to chat.
func TestSpansRecorded(t *testing.T) {
	_, ua := startFake(t, fakeprovider.Options{Rate5xx: 1})
	_, ub := startFake(t, fakeprovider.Options{})
	gw, sr := tracedGateway(t, []config.Deployment{
		{Name: "a", Adapter: "openai", BaseURL: ua, Model: "gpt-small", UpstreamModel: "up-a", Weight: 1_000_000, MaxContext: 1000},
		{Name: "b", Adapter: "openai", BaseURL: ub, Model: "gpt-small", UpstreamModel: "up-b", Weight: 1, MaxContext: 1000},
	})

	resp := post(t, gw, `{"model":"gpt-small","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`)
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !strings.Contains(string(body), "data: [DONE]") {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
	// The handler ends the chat span after the last write; wait for it.
	eventually(t, 2*time.Second, "chat span to end", func() bool { return len(spansNamed(sr.Ended(), "chat")) == 1 })

	if started, ended := len(sr.Started()), len(sr.Ended()); started != ended {
		t.Fatalf("%d spans started, %d ended", started, ended)
	}
	ended := sr.Ended()
	chats := spansNamed(ended, "chat")
	attempts := spansNamed(ended, "attempt")
	if len(chats) != 1 || len(attempts) != 2 {
		t.Fatalf("got %d chat, %d attempt spans (of %d)", len(chats), len(attempts), len(ended))
	}
	chat := chats[0]
	if chat.SpanKind() != trace.SpanKindServer {
		t.Errorf("chat kind %v", chat.SpanKind())
	}
	if v, _ := attr(chat, "gateway.tenant"); v.AsString() != "t1" {
		t.Errorf("tenant = %q", v.AsString())
	}
	if v, _ := attr(chat, "gen_ai.request.model"); v.AsString() != "gpt-small" {
		t.Errorf("chat model = %q", v.AsString())
	}
	if v, _ := attr(chat, "gateway.outcome"); v.AsString() != "ok" {
		t.Errorf("outcome = %q", v.AsString())
	}
	if chat.Status().Code == codes.Error {
		t.Errorf("chat status %v", chat.Status())
	}
	for _, kv := range chat.Attributes() {
		if strings.Contains(kv.Value.Emit(), testKey) {
			t.Errorf("chat span carries the API key in %s", kv.Key)
		}
	}

	for _, a := range attempts {
		if a.Parent().SpanID() != chat.SpanContext().SpanID() || a.Parent().TraceID() != chat.SpanContext().TraceID() {
			t.Errorf("attempt %v not parented to chat", a.SpanContext().SpanID())
		}
		if a.SpanKind() != trace.SpanKindClient {
			t.Errorf("attempt kind %v", a.SpanKind())
		}
		if v, _ := attr(a, "gen_ai.system"); v.AsString() != "openai" {
			t.Errorf("gen_ai.system = %q", v.AsString())
		}
	}
	failed, ok := attempts[0], attempts[1]
	if failed.StartTime().After(ok.StartTime()) {
		failed, ok = ok, failed
	}
	if v, _ := attr(failed, "gateway.deployment"); v.AsString() != "a" {
		t.Errorf("first attempt deployment %q", v.AsString())
	}
	if v, _ := attr(failed, "gen_ai.request.model"); v.AsString() != "up-a" {
		t.Errorf("first attempt model %q", v.AsString())
	}
	if failed.Status().Code != codes.Error {
		t.Errorf("failed attempt status %v", failed.Status())
	}
	if _, has := attr(failed, "gen_ai.usage.input_tokens"); has {
		t.Error("failed attempt has usage")
	}
	if v, _ := attr(ok, "gateway.deployment"); v.AsString() != "b" {
		t.Errorf("second attempt deployment %q", v.AsString())
	}
	if ok.Status().Code == codes.Error {
		t.Errorf("successful attempt status %v", ok.Status())
	}
	in, hasIn := attr(ok, "gen_ai.usage.input_tokens")
	outTok, hasOut := attr(ok, "gen_ai.usage.output_tokens")
	if !hasIn || !hasOut || in.AsInt64() <= 0 || outTok.AsInt64() != 5 {
		t.Errorf("usage attrs in=%v(%v) out=%v(%v)", in.AsInt64(), hasIn, outTok.AsInt64(), hasOut)
	}
}

// TestSpanClientCancel: a client that hangs up mid-stream ends the chat span
// with the client_cancel outcome, and every span ends.
func TestSpanClientCancel(t *testing.T) {
	_, u := startFake(t, fakeprovider.Options{TokensPerSec: 20})
	gw, sr := tracedGateway(t, []config.Deployment{
		{Name: "a", Adapter: "openai", BaseURL: u, Model: "gpt-small", UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000},
	})
	resp, err := postKey(gw.URL, bigBody(1000))
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(resp.Body)
	for got := 0; got < 2; {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if strings.HasPrefix(line, "data: {") {
			got++
		}
	}
	resp.Body.Close()
	http.DefaultClient.CloseIdleConnections()

	eventually(t, 3*time.Second, "chat span to end", func() bool { return len(spansNamed(sr.Ended(), "chat")) == 1 })
	eventually(t, time.Second, "all spans to end", func() bool { return len(sr.Started()) == len(sr.Ended()) })
	chat := spansNamed(sr.Ended(), "chat")[0]
	if v, _ := attr(chat, "gateway.outcome"); v.AsString() != "client_cancel" {
		t.Fatalf("outcome = %q", v.AsString())
	}
	attempts := spansNamed(sr.Ended(), "attempt")
	if n := len(attempts); n != 1 {
		t.Fatalf("%d attempt spans", n)
	}
	if c := attempts[0].Status().Code; c == codes.Error {
		t.Errorf("attempt cut short by the client has status Error, want Unset")
	}
}

// TestSpanClientRejectionNotError: requests refused for the client's own
// reasons record their outcome but leave the server span's status Unset, as
// the OpenTelemetry HTTP conventions do for 4xx.
func TestSpanClientRejectionNotError(t *testing.T) {
	_, u := startFake(t, fakeprovider.Options{})
	gw, sr := tracedGateway(t, []config.Deployment{
		{Name: "a", Adapter: "openai", BaseURL: u, Model: "gpt-small", UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000},
	})
	resp, err := postAuth(gw.URL, streamBody, "Bearer wrong")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status %d", resp.StatusCode)
	}
	eventually(t, 3*time.Second, "chat span to end", func() bool { return len(spansNamed(sr.Ended(), "chat")) == 1 })
	chat := spansNamed(sr.Ended(), "chat")[0]
	if v, _ := attr(chat, "gateway.outcome"); v.AsString() != "unauthorized" {
		t.Fatalf("outcome = %q", v.AsString())
	}
	if c := chat.Status().Code; c != codes.Unset {
		t.Errorf("chat status %v, want Unset", chat.Status())
	}
}

// TestSpanContinuesTraceparent: with the W3C propagator installed (as
// telemetry.Setup does), an incoming traceparent is the parent of chat.
func TestSpanContinuesTraceparent(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })

	_, u := startFake(t, fakeprovider.Options{})
	gw, sr := tracedGateway(t, []config.Deployment{
		{Name: "a", Adapter: "openai", BaseURL: u, Model: "gpt-small", UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000},
	})
	req, _ := http.NewRequest("POST", gw.URL+"/v1/chat/completions", strings.NewReader(streamBody))
	req.Header.Set("Authorization", "Bearer "+testKey)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	eventually(t, 2*time.Second, "chat span to end", func() bool { return len(spansNamed(sr.Ended(), "chat")) == 1 })
	chat := spansNamed(sr.Ended(), "chat")[0]
	if got := chat.SpanContext().TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("trace id %s", got)
	}
	if got := chat.Parent().SpanID().String(); got != "00f067aa0ba902b7" || !chat.Parent().IsRemote() {
		t.Errorf("parent %s remote=%v", got, chat.Parent().IsRemote())
	}
}
