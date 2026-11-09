package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/sse"
	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

const maxBodyBytes = 1 << 20

// sseSink writes each chunk as one flushed SSE data frame.
type sseSink struct {
	w            http.ResponseWriter
	sw           *sse.Writer
	writeTimeout time.Duration
	started      bool
}

func newSSESink(w http.ResponseWriter, writeTimeout time.Duration) *sseSink {
	return &sseSink{w: w, sw: sse.NewWriter(w), writeTimeout: writeTimeout}
}

func (s *sseSink) start() {
	h := s.w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	s.w.WriteHeader(http.StatusOK)
	s.started = true
}

func (s *sseSink) deadline() error {
	if s.writeTimeout <= 0 {
		return nil
	}
	err := s.sw.SetWriteDeadline(time.Now().Add(s.writeTimeout))
	if errors.Is(err, http.ErrNotSupported) {
		return nil // e.g. httptest.ResponseRecorder
	}
	return err
}

func (s *sseSink) Send(c upstream.Chunk) error {
	if !s.started {
		s.start()
	}
	if err := s.deadline(); err != nil {
		return err
	}
	if err := s.sw.WriteData(c.Data); err != nil {
		return slowOr(err)
	}
	return slowOr(s.sw.Flush())
}

// slowOr wraps err with stream.ErrSlowClient when it is a write-deadline
// expiry; other errors (the client hung up) pass through unchanged.
func slowOr(err error) error {
	if err == nil {
		return nil
	}
	var ne net.Error
	if errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
		return fmt.Errorf("%w: %w", stream.ErrSlowClient, err)
	}
	return err
}

func (s *sseSink) done() {
	_ = s.deadline()
	_ = s.sw.WriteDone()
	_ = s.sw.Flush()
}

func (s *sseSink) errorFrame(typ, msg string) {
	_ = s.deadline()
	_ = s.sw.WriteEvent("error", errorJSON(typ, msg))
	_ = s.sw.Flush()
}

// bufferSink collects a whole completion for a non-streaming request.
type bufferSink struct {
	text  []byte
	usage *upstream.Usage
}

func (b *bufferSink) Send(c upstream.Chunk) error {
	b.text = append(b.text, c.Text...)
	if c.Usage != nil {
		u := *c.Usage
		b.usage = &u
	}
	return nil
}

type tenantCtxKey struct{}

// TenantFrom returns the tenant the chat handler authenticated for ctx.
func TenantFrom(ctx context.Context) (ledger.Tenant, bool) {
	t, ok := ctx.Value(tenantCtxKey{}).(ledger.Tenant)
	return t, ok
}

func (s *server) handleChat(w http.ResponseWriter, r *http.Request) {
	if s.deps.Auth == nil {
		writeError(w, http.StatusServiceUnavailable, "auth_unavailable", "authentication is not configured")
		return
	}
	tenant, err := s.deps.Auth.Tenant(r.Context(), r.Header.Get("Authorization"))
	switch {
	case errors.Is(err, auth.ErrUnauthorized):
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid API key")
		return
	case err != nil:
		writeError(w, http.StatusServiceUnavailable, "auth_unavailable", "could not verify the API key")
		return
	}
	r = r.WithContext(context.WithValue(r.Context(), tenantCtxKey{}, tenant))

	if s.deps.Limiter != nil {
		dec, err := s.deps.Limiter.Allow(r.Context(), tenant.ID, tenant.RPMLimit, tenant.RPMLimit)
		switch {
		case err != nil:
			if r.Context().Err() != nil {
				return // client went away; nothing to write
			}
			writeError(w, http.StatusServiceUnavailable, "limiter_unavailable", "rate limiter is unavailable")
			return
		case !dec.Allowed:
			secs := int(math.Ceil(dec.RetryAfter.Seconds()))
			if secs < 1 {
				secs = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
			return
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req upstream.ChatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "request body must be valid chat completion JSON")
		return
	}
	if req.Model == "" {
		writeError(w, http.StatusBadRequest, "invalid_request", "model is required")
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "messages must not be empty")
		return
	}

	if req.Stream {
		s.serveStream(w, r, req)
	} else {
		s.serveBuffered(w, r, req)
	}
}

func (s *server) serveStream(w http.ResponseWriter, r *http.Request, req upstream.ChatRequest) {
	sink := newSSESink(w, s.deps.WriteTimeout)
	out := s.deps.Proxy.Serve(r.Context(), req, sink)
	switch {
	case out.Err == nil:
		sink.done()
	case out.Flushed == 0 && !sink.started:
		s.writeOutcomeError(w, out)
	case errors.Is(out.Err, stream.ErrSlowClient):
		abortConn(w)
	default:
		if _, typ, ok := upstreamError(out.ErrKind); ok {
			sink.errorFrame(typ, out.Err.Error())
		}
	}
}

// abortConn drops a client that stopped reading. Closing normally would try to
// deliver the unsent backlog first, which never finishes; a zero-linger close
// resets the connection and frees its kernel buffers immediately.
func abortConn(w http.ResponseWriter) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return // not hijackable; the server closes the connection itself
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = conn.Close()
}

func (s *server) serveBuffered(w http.ResponseWriter, r *http.Request, req upstream.ChatRequest) {
	sink := &bufferSink{}
	out := s.deps.Proxy.Serve(r.Context(), req, sink)
	if out.Err != nil {
		s.writeOutcomeError(w, out)
		return
	}
	var u upstream.Usage
	if sink.usage != nil {
		u = *sink.usage
	}
	resp := map[string]any{
		"id":      "chatcmpl-" + randomID(),
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   req.Model,
		"choices": []map[string]any{{
			"index":         0,
			"message":       map[string]any{"role": "assistant", "content": string(sink.text)},
			"finish_reason": "stop",
		}},
		"usage": map[string]any{
			"prompt_tokens":     u.PromptTokens,
			"completion_tokens": u.CompletionTokens,
			"total_tokens":      u.PromptTokens + u.CompletionTokens,
		},
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// writeOutcomeError reports a failure before anything reached the client.
func (s *server) writeOutcomeError(w http.ResponseWriter, out proxy.Outcome) {
	if errors.Is(out.Err, router.ErrUnknownModel) {
		writeError(w, http.StatusBadRequest, "model_not_found", "no deployment serves the requested model")
		return
	}
	if errors.Is(out.Err, router.ErrNoHealthy) {
		writeError(w, http.StatusServiceUnavailable, "no_healthy_deployment", "no healthy deployment available for the requested model")
		return
	}
	status, typ, ok := upstreamError(out.ErrKind)
	if !ok {
		return // client is gone; nothing to write
	}
	writeError(w, status, typ, out.Err.Error())
}

func randomID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
