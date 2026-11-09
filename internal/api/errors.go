package api

import (
	"encoding/json"
	"net/http"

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
	case upstream.KindCanceled:
		return 0, "", false
	}
	return http.StatusBadGateway, "upstream_server_error", true
}
