package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/sse"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func newGatewayFor(t *testing.T, fp *fakeprovider.Provider) *httptest.Server {
	t.Helper()
	up := httptest.NewServer(fp)
	t.Cleanup(up.Close)
	return newRoutedGateway(t, []config.Deployment{{
		Name: "fake", Adapter: "openai", BaseURL: up.URL, Model: "gpt-small",
		UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000,
	}}, "")
}

// newRoutedGateway serves the given deployments behind a weighted router.
func newRoutedGateway(t *testing.T, ds []config.Deployment, adminToken string) *httptest.Server {
	t.Helper()
	rt := router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	p := proxy.New(proxy.Deps{
		Client: upstream.NewClient(&http.Client{}, 2*time.Second, 2*time.Second),
		Router: rt,
	}, proxy.Options{ChanSize: 64})
	gw := httptest.NewServer(api.NewServer(api.Deps{
		Proxy: p, Router: rt, AdminToken: adminToken, WriteTimeout: 5 * time.Second, Auth: stubAuth{},
	}))
	t.Cleanup(gw.Close)
	return gw
}

func newGateway(t *testing.T, fp fakeprovider.Options) *httptest.Server {
	return newGatewayFor(t, fakeprovider.New(fp))
}

const testKey = "sk-test"

// stubAuth accepts the fixed testKey and rejects everything else.
type stubAuth struct{}

func (stubAuth) Tenant(_ context.Context, header string) (ledger.Tenant, error) {
	if header == "Bearer "+testKey {
		return ledger.Tenant{ID: "t1", BudgetMicroUSD: 1 << 40, RPMLimit: 1000}, nil
	}
	return ledger.Tenant{}, auth.ErrUnauthorized
}

// postAuth posts body with the given Authorization header ("" sends none).
func postAuth(url, body, authz string) (*http.Response, error) {
	req, err := http.NewRequest("POST", url+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	return http.DefaultClient.Do(req)
}

// postKey posts body with the valid test key.
func postKey(url, body string) (*http.Response, error) {
	return postAuth(url, body, "Bearer "+testKey)
}

func post(t *testing.T, gw *httptest.Server, body string) *http.Response {
	t.Helper()
	resp, err := postKey(gw.URL, body)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

const streamBody = `{"model":"gpt-small","stream":true,"messages":[{"role":"user","content":"hi"}]}`

func tokens(n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "tok%04d ", i)
	}
	return b.String()
}

type frame struct {
	name string
	data string
}

func readFrames(t *testing.T, r io.Reader) []frame {
	t.Helper()
	rd := sse.NewReader(r, 1<<20)
	var out []frame
	for {
		ev, err := rd.Next()
		if err != nil {
			return out
		}
		out = append(out, frame{ev.Name, string(ev.Data)})
	}
}

func contentOf(t *testing.T, data string) string {
	t.Helper()
	var c struct {
		Choices []struct {
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(data), &c); err != nil {
		t.Fatalf("bad frame %q: %v", data, err)
	}
	if len(c.Choices) == 0 {
		return ""
	}
	return c.Choices[0].Delta.Content
}

func TestChatStreamsIntact(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{})
	resp := post(t, gw, `{"model":"gpt-small","stream":true,"max_tokens":50,"messages":[{"role":"user","content":"hi"}]}`)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type %q", ct)
	}
	frames := readFrames(t, resp.Body)
	if len(frames) == 0 || frames[len(frames)-1].data != "[DONE]" {
		t.Fatalf("last frame not [DONE]: %+v", frames)
	}
	var text strings.Builder
	for _, f := range frames[:len(frames)-1] {
		if f.name != "" {
			t.Fatalf("unexpected event %q", f.name)
		}
		text.WriteString(contentOf(t, f.data))
	}
	if text.String() != tokens(50) {
		t.Fatalf("text = %q", text.String())
	}
}

func TestChatErrorFrameOnDrop(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{DropAfterK: 5})
	resp := post(t, gw, streamBody)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	frames := readFrames(t, resp.Body)
	if len(frames) != 6 {
		t.Fatalf("want 5 data frames + error, got %+v", frames)
	}
	for _, f := range frames[:5] {
		if f.name != "" || f.data == "[DONE]" {
			t.Fatalf("bad data frame %+v", f)
		}
	}
	last := frames[5]
	if last.name != "error" {
		t.Fatalf("last frame %+v", last)
	}
	var e struct {
		Error struct{ Type, Message string } `json:"error"`
	}
	if err := json.Unmarshal([]byte(last.data), &e); err != nil || e.Error.Type != "upstream_dropped" {
		t.Fatalf("error frame %q (%v)", last.data, err)
	}
}

func TestChatNonStream(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{})
	resp := post(t, gw, `{"model":"gpt-small","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var out struct {
		Object  string `json:"object"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out.Object != "chat.completion" || out.Model != "gpt-small" || len(out.Choices) != 1 {
		t.Fatalf("%+v", out)
	}
	if out.Choices[0].Message.Content != tokens(16) || out.Choices[0].Message.Role != "assistant" || out.Choices[0].FinishReason != "stop" {
		t.Fatalf("choice %+v", out.Choices[0])
	}
	if out.Usage.CompletionTokens != 16 || out.Usage.TotalTokens != out.Usage.PromptTokens+16 {
		t.Fatalf("usage %+v", out.Usage)
	}
}

func errType(t *testing.T, resp *http.Response) string {
	t.Helper()
	var e struct {
		Error struct{ Type, Message string } `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
		t.Fatal(err)
	}
	return e.Error.Type
}

func TestChatValidation(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{})
	for name, body := range map[string]string{
		"bad json":    `{`,
		"no model":    `{"messages":[{"role":"user","content":"x"}]}`,
		"no messages": `{"model":"gpt-small","messages":[]}`,
	} {
		resp := post(t, gw, body)
		if resp.StatusCode != 400 || errType(t, resp) != "invalid_request" {
			t.Fatalf("%s: status %d", name, resp.StatusCode)
		}
	}
	big := `{"model":"gpt-small","messages":[{"role":"user","content":"` + strings.Repeat("a", 1<<20) + `"}]}`
	if resp := post(t, gw, big); resp.StatusCode != 400 {
		t.Fatalf("oversize: status %d", resp.StatusCode)
	}
}

func TestChatUnknownModel(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{})
	resp := post(t, gw, `{"model":"nope","messages":[{"role":"user","content":"x"}]}`)
	if resp.StatusCode != 400 || errType(t, resp) != "model_not_found" {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestChatUpstreamErrorBeforeFirstByte(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{Rate5xx: 1})
	resp := post(t, gw, streamBody)
	if resp.StatusCode != 502 || errType(t, resp) != "upstream_server_error" {
		t.Fatalf("status %d", resp.StatusCode)
	}
	gw2 := newGateway(t, fakeprovider.Options{Rate429: 1})
	resp = post(t, gw2, streamBody)
	if resp.StatusCode != 502 || errType(t, resp) != "upstream_rate_limited" {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestHealthz(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{})
	resp, err := http.Get(gw.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !bytes.Contains(b, []byte(`"ok"`)) {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
}

func TestClientDisconnectCancelsUpstream(t *testing.T) {
	up := fakeprovider.New(fakeprovider.Options{TokensPerSec: 200})
	gw := newGatewayFor(t, up)

	body := `{"model":"gpt-small","stream":true,"max_tokens":100000,"messages":[{"role":"user","content":"hi"}]}`
	resp, err := postKey(gw.URL, body)
	if err != nil {
		t.Fatal(err)
	}
	rd := sse.NewReader(resp.Body, 1<<20)
	for i := 0; i < 3; i++ {
		if _, err := rd.Next(); err != nil {
			t.Fatal(err)
		}
	}
	resp.Body.Close()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !up.Stats().LastCancelAt.IsZero() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("upstream never observed cancellation")
}

func TestChatRequiresKey(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{})
	for name, authz := range map[string]string{
		"missing": "", "wrong": "Bearer nope", "no scheme": testKey, "empty": "Bearer ",
	} {
		resp, err := postAuth(gw.URL, streamBody, authz)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 401 || errType(t, resp) != "invalid_api_key" {
			t.Fatalf("%s: status %d, want 401 invalid_api_key", name, resp.StatusCode)
		}
		resp.Body.Close()
	}
}

type failingAuth struct{}

func (failingAuth) Tenant(context.Context, string) (ledger.Tenant, error) {
	return ledger.Tenant{}, errors.New("db down")
}

func TestAuthBackendDown503(t *testing.T) {
	rt := router.New(nil, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	gw := httptest.NewServer(api.NewServer(api.Deps{Router: rt, Auth: failingAuth{}}))
	t.Cleanup(gw.Close)
	resp, err := postKey(gw.URL, streamBody)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 503 || errType(t, resp) != "auth_unavailable" {
		t.Fatalf("status %d, want 503 auth_unavailable", resp.StatusCode)
	}
}

func TestIdempotencyKeyTooLong(t *testing.T) {
	gw := newGateway(t, fakeprovider.Options{})
	send := func(key string) *http.Response {
		req, _ := http.NewRequest("POST", gw.URL+"/v1/chat/completions", strings.NewReader(streamBody))
		req.Header.Set("Authorization", "Bearer "+testKey)
		req.Header.Set("Idempotency-Key", key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}
	resp := send(strings.Repeat("k", 256))
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("256-byte key: status %d, want 400", resp.StatusCode)
	}
	b, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(b), `"invalid_idempotency_key"`) {
		t.Fatalf("body = %s", b)
	}
	if resp := send(strings.Repeat("k", 255)); resp.StatusCode != http.StatusOK {
		t.Fatalf("255-byte key: status %d, want 200", resp.StatusCode)
	}
}
