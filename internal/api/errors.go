package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/tarang802/llm-gateway/internal/upstream"
)

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

func errorJSON(typ, msg string) []byte {
	b, _ := json.Marshal(errorBody{Error: errorDetail{Type: typ, Message: msg}})
	return b
}

// writeError writes {"error":{"type":..,"message":..}} with the given status.
func writeError(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(errorJSON(typ, msg))
}

// upstreamError maps an upstream failure kind to the HTTP status used before
// any byte is sent and the error type used both there and in an in-stream
// error frame. ok is false for KindCanceled, where nothing should be written.
func upstreamError(k upstream.Kind) (status int, typ string, ok bool) {
	switch k {
	case upstream.KindRateLimited:
		return http.StatusBadGateway, "upstream_rate_limited", true
	case upstream.KindTimeout:
		return http.StatusBadGateway, "upstream_timeout", true
	case upstream.KindDropped:
		return http.StatusBadGateway, "upstream_dropped", true
	case upstream.KindMalformed:
		return http.StatusBadGateway, "upstream_malformed", true
	case upstream.KindClient:
		return http.StatusBadRequest, "upstream_client_error", true
	case upstream.KindAuth:
		return http.StatusBadGateway, "upstream_auth_error", true
	case upstream.KindCanceled:
		return 0, "", false
	}
	return http.StatusBadGateway, "upstream_server_error", true
}

// upstreamMessages are the client-facing messages per upstream error type.
// The full error, which can carry internal URLs, addresses and provider
// text, is only logged.
var upstreamMessages = map[string]string{
	"upstream_rate_limited": "the upstream deployment is rate limited",
	"upstream_timeout":      "the upstream deployment timed out",
	"upstream_dropped":      "the upstream stream ended unexpectedly",
	"upstream_malformed":    "the upstream deployment sent a malformed response",
	"upstream_client_error": "the upstream deployment rejected the request",
	"upstream_auth_error":   "the upstream deployment refused the gateway's credentials",
	"upstream_server_error": "the upstream deployment failed",
}

// upstreamClientMessage is the client-safe message for an upstream failure
// of type typ. Only a provider 4xx forwards the provider's own message,
// sanitized, because it usually tells the caller what to fix.
func upstreamClientMessage(typ string, err error) string {
	msg := upstreamMessages[typ]
	if msg == "" {
		msg = "the upstream request failed"
	}
	var se *upstream.StatusError
	if typ == "upstream_client_error" && errors.As(err, &se) {
		if detail := sanitizeProviderMessage(providerMessage(se.Message)); detail != "" {
			msg = capBytes(msg+": "+detail, maxProviderMessage)
		}
	}
	return msg
}

// providerMessage extracts the human-readable message from an error body:
// {"error":{"message":..}}, {"error":".."}, {"message":..}, or the raw text
// when it is a single line of plain text. Anything else, such as an HTML
// error page from a proxy in between, yields "".
func providerMessage(body string) string {
	body = strings.TrimSpace(body)
	var v struct {
		Error   json.RawMessage `json:"error"`
		Message string          `json:"message"`
	}
	if json.Unmarshal([]byte(body), &v) != nil {
		if strings.ContainsAny(body, "\n\r<>") {
			return ""
		}
		return body
	}
	var nested struct {
		Message string `json:"message"`
	}
	var flat string
	switch {
	case json.Unmarshal(v.Error, &nested) == nil && nested.Message != "":
		return nested.Message
	case json.Unmarshal(v.Error, &flat) == nil && flat != "":
		return flat
	case v.Message != "":
		return v.Message
	}
	return ""
}

const maxProviderMessage = 256

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)bearer\s+\S+`),                        // bearer tokens
	regexp.MustCompile(`\b(?:sk|pk|rk)[-_][A-Za-z0-9_\-.*…]{4,}`), // sk-..., sk-proj-..., pk_..., rk-...
	regexp.MustCompile(`[A-Fa-f0-9]{24,}`),                        // long hex runs
	regexp.MustCompile(`[A-Za-z0-9+/_\-]{24,}={0,2}`),             // long base64 runs
}

// sanitizeProviderMessage strips anything that looks like a credential and
// caps the result at maxProviderMessage bytes on a rune boundary.
func sanitizeProviderMessage(s string) string {
	for _, re := range secretPatterns {
		s = re.ReplaceAllString(s, "[redacted]")
	}
	return capBytes(strings.Join(strings.Fields(s), " "), maxProviderMessage)
}

// capBytes cuts s to at most n bytes on a rune boundary.
func capBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
