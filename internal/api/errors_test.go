package api_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tarang802/llm-gateway/internal/config"
)

func oneDeployment(url string) []config.Deployment {
	return []config.Deployment{{
		Name: "d", Adapter: "openai", BaseURL: url, Model: "gpt-small",
		UpstreamModel: "gpt-small", Weight: 1, MaxContext: 1000,
	}}
}

func errorOf(t *testing.T, resp *http.Response) (typ, msg, raw string) {
	t.Helper()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var body struct {
		Error struct{ Type, Message string } `json:"error"`
	}
	if err := json.Unmarshal(b, &body); err != nil {
		t.Fatalf("body %q: %v", b, err)
	}
	return body.Error.Type, body.Error.Message, string(b)
}

func TestUnreachableUpstreamHidesAddress(t *testing.T) {
	// Port 1 on loopback refuses the connection.
	gw := newRoutedGateway(t, oneDeployment("http://127.0.0.1:1"), "")
	for _, body := range []string{streamBody, strings.Replace(streamBody, `"stream":true`, `"stream":false`, 1)} {
		resp := post(t, gw, body)
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("status %d, want 502", resp.StatusCode)
		}
		typ, msg, raw := errorOf(t, resp)
		if typ != "upstream_server_error" || msg == "" {
			t.Fatalf("error = %s", raw)
		}
		for _, leak := range []string{"127.0.0.1", ":1", "dial", "connect", "chat/completions"} {
			if strings.Contains(raw, leak) {
				t.Fatalf("client body leaks %q: %s", leak, raw)
			}
		}
	}
}

func TestProviderClientErrorIsSanitized(t *testing.T) {
	const key = "sk-proj-Abcdef0123456789Abcdef0123456789"
	long := strings.Repeat("too long ", 80)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintf(w, `{"error":{"message":"Invalid request, key echoed: %s. Header was Bearer %s. %s","type":"invalid_request_error"}}`, key, key, long)
	}))
	t.Cleanup(up.Close)
	gw := newRoutedGateway(t, oneDeployment(up.URL), "")
	resp := post(t, gw, streamBody)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", resp.StatusCode)
	}
	typ, msg, raw := errorOf(t, resp)
	if typ != "upstream_client_error" {
		t.Fatalf("type %q", typ)
	}
	if !strings.Contains(msg, "Invalid request, key echoed") {
		t.Fatalf("provider message not forwarded: %q", msg)
	}
	if strings.Contains(raw, "Abcdef0123456789") || strings.Contains(raw, "sk-proj") {
		t.Fatalf("client body leaks the key: %s", raw)
	}
	if len(msg) > 256 {
		t.Fatalf("message is %d bytes, want <= 256", len(msg))
	}
	if strings.Contains(raw, up.URL) || strings.Contains(raw, "status 400") {
		t.Fatalf("client body leaks internal error text: %s", raw)
	}
}

// TestProviderAuthErrorIsGatewayFault: a 401 or 403 means the gateway's own
// provider credential was refused. The caller gets a 502 with a fixed
// message and none of the provider's text.
func TestProviderAuthErrorIsGatewayFault(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			fmt.Fprint(w, `{"error":{"message":"Incorrect API key provided: sk-proj-Abcd...6789"}}`)
		}))
		gw := newRoutedGateway(t, oneDeployment(up.URL), "")
		resp := post(t, gw, streamBody)
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("%d: status %d, want 502", code, resp.StatusCode)
		}
		typ, _, raw := errorOf(t, resp)
		if typ != "upstream_auth_error" {
			t.Fatalf("%d: type %q", code, typ)
		}
		if strings.Contains(raw, "Incorrect API key") || strings.Contains(raw, "sk-proj") {
			t.Fatalf("%d: provider text forwarded: %s", code, raw)
		}
		up.Close()
	}
}

// TestProviderNonJSONErrorNotForwarded: an HTML or multi-line plain body
// (an intermediate proxy's error page) is not forwarded to the caller.
func TestProviderNonJSONErrorNotForwarded(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, "<html><body>\n<h1>400 Bad Request</h1>\n<hr>nginx/1.25.3 on internal-lb-7</body></html>")
	}))
	t.Cleanup(up.Close)
	gw := newRoutedGateway(t, oneDeployment(up.URL), "")
	resp := post(t, gw, streamBody)
	_, msg, raw := errorOf(t, resp)
	if strings.Contains(raw, "nginx") || strings.Contains(raw, "internal-lb") || strings.Contains(raw, "<html") {
		t.Fatalf("proxy page forwarded: %s", raw)
	}
	if msg != "the upstream deployment rejected the request" {
		t.Fatalf("msg %q", msg)
	}
}

func TestInStreamErrorFrameIsFixed(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi \"}}]}\n\n")
		fmt.Fprint(w, "event: error\ndata: {\"error\":{\"message\":\"backend 10.0.3.7:8000 failed, key sk-live-0123456789abcdef\"}}\n\n")
	}))
	t.Cleanup(up.Close)
	gw := newRoutedGateway(t, oneDeployment(up.URL), "")
	resp := post(t, gw, streamBody)
	frames := readFrames(t, resp.Body)
	last := frames[len(frames)-1]
	if last.name != "error" {
		t.Fatalf("last frame = %+v", last)
	}
	for _, leak := range []string{"10.0.3.7", "sk-live", "upstream:", "error event"} {
		if strings.Contains(last.data, leak) {
			t.Fatalf("error frame leaks %q: %s", leak, last.data)
		}
	}
	if !strings.Contains(last.data, `"type":"upstream_server_error"`) {
		t.Fatalf("error frame = %s", last.data)
	}
}
