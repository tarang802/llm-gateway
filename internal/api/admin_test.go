package api_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
)

func twoDeployments(t *testing.T, a, b *fakeprovider.Provider) []config.Deployment {
	t.Helper()
	ua := httptest.NewServer(a)
	ub := httptest.NewServer(b)
	t.Cleanup(ua.Close)
	t.Cleanup(ub.Close)
	return []config.Deployment{
		{Name: "a", Adapter: "openai", BaseURL: ua.URL, Model: "gpt-small", UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000},
		{Name: "b", Adapter: "openai", BaseURL: ub.URL, Model: "gpt-small", UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000},
	}
}

func adminGet(t *testing.T, gw *httptest.Server, auth string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("GET", gw.URL+"/admin/deployments", nil)
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestAdminRequiresToken(t *testing.T) {
	ds := twoDeployments(t, fakeprovider.New(fakeprovider.Options{}), fakeprovider.New(fakeprovider.Options{}))
	gw := newRoutedGateway(t, ds, "secret")
	for name, auth := range map[string]string{
		"missing": "", "wrong": "Bearer nope", "no scheme": "secret", "prefix": "Bearer secre",
	} {
		if resp := adminGet(t, gw, auth); resp.StatusCode != 401 {
			t.Fatalf("%s: status %d, want 401", name, resp.StatusCode)
		}
	}
	resp := adminGet(t, gw, "Bearer secret")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	var out []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 || out[0]["name"] != "a" || out[0]["model"] != "gpt-small" {
		t.Fatalf("body = %+v", out)
	}
	for _, k := range []string{"weight", "breaker", "ewma_ttft_ms"} {
		if _, ok := out[0][k]; !ok {
			t.Fatalf("missing field %q in %+v", k, out[0])
		}
	}
}

func TestAdminDisabledWithEmptyToken(t *testing.T) {
	ds := twoDeployments(t, fakeprovider.New(fakeprovider.Options{}), fakeprovider.New(fakeprovider.Options{}))
	gw := newRoutedGateway(t, ds, "")
	for _, auth := range []string{"", "Bearer ", "Bearer x"} {
		if resp := adminGet(t, gw, auth); resp.StatusCode != 401 {
			t.Fatalf("auth %q: status %d, want 401", auth, resp.StatusCode)
		}
	}
}

func TestAdminShowsOpenBreaker(t *testing.T) {
	a := fakeprovider.New(fakeprovider.Options{Rate429: 1, RetryAfter: 60 * time.Second})
	b := fakeprovider.New(fakeprovider.Options{})
	gw := newRoutedGateway(t, twoDeployments(t, a, b), "secret")
	for i := 0; i < 50 && a.Stats().Requests == 0; i++ {
		post(t, gw, streamBody)
	}
	resp := adminGet(t, gw, "Bearer secret")
	var out []struct {
		Name    string `json:"name"`
		Breaker struct {
			State     string `json:"state"`
			OpenUntil string `json:"open_until"`
		} `json:"breaker"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out[0].Name != "a" || out[0].Breaker.State != "open" || out[0].Breaker.OpenUntil == "" {
		t.Fatalf("a = %+v, want open", out[0])
	}
	if out[1].Breaker.State != "closed" {
		t.Fatalf("b = %+v, want closed", out[1])
	}
}

func TestTrafficLeavesFailingDeployment(t *testing.T) {
	a := fakeprovider.New(fakeprovider.Options{Rate429: 1, RetryAfter: 60 * time.Second})
	b := fakeprovider.New(fakeprovider.Options{})
	gw := newRoutedGateway(t, twoDeployments(t, a, b), "")
	ok := 0
	for i := 0; i < 200; i++ {
		resp := post(t, gw, streamBody)
		if resp.StatusCode == 200 {
			ok++
		}
		readFrames(t, resp.Body)
	}
	if ok < 199 {
		t.Fatalf("%d of 200 requests succeeded, want >= 199", ok)
	}
	if n := a.Stats().Requests; n > 1 {
		t.Fatalf("A received %d requests, want <= 1", n)
	}
}

func TestUnknownModel400(t *testing.T) {
	a := fakeprovider.New(fakeprovider.Options{})
	b := fakeprovider.New(fakeprovider.Options{})
	gw := newRoutedGateway(t, twoDeployments(t, a, b), "")
	resp := post(t, gw, `{"model":"nope","stream":true,"messages":[{"role":"user","content":"x"}]}`)
	if resp.StatusCode != 400 || errType(t, resp) != "model_not_found" {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if a.Stats().Requests+b.Stats().Requests != 0 {
		t.Fatal("fake providers received requests for an unknown model")
	}
}

func TestNoHealthyDeployment503(t *testing.T) {
	a := fakeprovider.New(fakeprovider.Options{Rate429: 1, RetryAfter: 60 * time.Second})
	ua := httptest.NewServer(a)
	t.Cleanup(ua.Close)
	gw := newRoutedGateway(t, []config.Deployment{{
		Name: "a", Adapter: "openai", BaseURL: ua.URL, Model: "gpt-small", UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000,
	}}, "")
	post(t, gw, streamBody) // trips the breaker
	resp := post(t, gw, streamBody)
	if resp.StatusCode != 503 || errType(t, resp) != "no_healthy_deployment" {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestAdminDoesNotExposeAPIKey(t *testing.T) {
	ds := twoDeployments(t, fakeprovider.New(fakeprovider.Options{}), fakeprovider.New(fakeprovider.Options{}))
	ds[0].APIKeyEnv = "UPSTREAM_KEY_A"
	ds[0].APIKey = config.Secret("sk-admin-leak-check-0123456789")
	gw := newRoutedGateway(t, ds, "secret")
	resp := adminGet(t, gw, "Bearer secret")
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "sk-admin-leak-check") {
		t.Fatalf("admin output leaks the upstream key: %s", body)
	}
}
