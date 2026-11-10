package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/sse"
	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.27.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	maxBodyBytes = 1 << 20
	// maxIdempotencyKey keeps keys well inside Postgres's btree row limit.
	maxIdempotencyKey = 255
)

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
	if !s.started {
		s.start() // a stream with no chunks still answers as SSE
	}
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

// Request outcomes, the label values of gateway_requests_total.
const (
	outOK            = "ok"
	outClientError   = "client_error"
	outUnauthorized  = "unauthorized"
	outRateLimited   = "rate_limited"
	outBudgetExceed  = "budget_exceeded"
	outDuplicate     = "duplicate"
	outUpstreamError = "upstream_error"
	outNoHealthy     = "no_healthy"
	outUnavailable   = "unavailable"
	outClientGone    = "client_gone"
)

// Chat span attributes beyond the GenAI semantic conventions.
const (
	attrTenant    = attribute.Key("gateway.tenant")
	attrOutcome   = attribute.Key("gateway.outcome")
	attrErrorType = attribute.Key("error.type")
)

// chatTrace carries what the chat span needs from deep in the handler.
type chatTrace struct {
	errType   string // upstream error type of a failed proxied request
	requestID string // ledger request ID, when the request was budgeted
}

type chatTraceKey struct{}

// handleChat counts every chat request once, by outcome, and times it. It
// also wraps the request in a "chat" server span, continuing an incoming
// traceparent, which ends on every path, a panic included.
func (s *server) handleChat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	ctx, span := s.deps.Tracer.Start(ctx, "chat", trace.WithSpanKind(trace.SpanKindServer))
	ct := &chatTrace{}
	outcome := "panic" // what the span reports if chat never returns
	defer func() { endChatSpan(span, outcome, ct.errType) }()

	outcome = s.chat(w, r.WithContext(context.WithValue(ctx, chatTraceKey{}, ct)))
	s.deps.Metrics.Request(outcome)
	s.deps.Metrics.StreamDuration(time.Since(start))
}

// endChatSpan records the request outcome on span and ends it: "ok",
// "client_cancel", or an error type. A failed upstream request reports its
// upstream error type (upstream_timeout, ...); anything else reports its
// requests-metric outcome. Only server-side failures set status Error;
// requests refused for the client's own reasons (auth, rate limit, budget,
// duplicate key, bad request) leave it Unset, as the HTTP conventions do
// for 4xx.
func endChatSpan(span trace.Span, outcome, errType string) {
	o := outcome
	switch {
	case outcome == outClientGone:
		o = "client_cancel"
	case outcome == outUpstreamError && errType != "":
		o = errType
	}
	span.SetAttributes(attrOutcome.String(o))
	switch outcome {
	case outOK, outClientGone:
	case outUnauthorized, outRateLimited, outBudgetExceed, outDuplicate, outClientError:
		span.SetAttributes(attrErrorType.String(o))
	default:
		span.SetAttributes(attrErrorType.String(o))
		span.SetStatus(codes.Error, o)
	}
	span.End()
}

// outcomeOf classifies a served request for the requests metric.
func outcomeOf(out proxy.Outcome) string {
	switch {
	case out.Err == nil:
		return outOK
	case errors.Is(out.Err, router.ErrUnknownModel):
		return outClientError
	case errors.Is(out.Err, router.ErrNoHealthy):
		return outNoHealthy
	case out.ClientGone || out.ErrKind == upstream.KindCanceled:
		return outClientGone
	case out.ErrKind == upstream.KindClient:
		return outClientError
	}
	return outUpstreamError
}

func (s *server) chat(w http.ResponseWriter, r *http.Request) string {
	if s.deps.Auth == nil {
		writeError(w, http.StatusServiceUnavailable, "auth_unavailable", "authentication is not configured")
		return outUnavailable
	}
	tenant, err := s.deps.Auth.Tenant(r.Context(), r.Header.Get("Authorization"))
	switch {
	case errors.Is(err, auth.ErrUnauthorized):
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "missing or invalid API key")
		return outUnauthorized
	case err != nil:
		writeError(w, http.StatusServiceUnavailable, "auth_unavailable", "could not verify the API key")
		return outUnavailable
	}
	r = r.WithContext(context.WithValue(r.Context(), tenantCtxKey{}, tenant))
	span := trace.SpanFromContext(r.Context())
	span.SetAttributes(attrTenant.String(tenant.ID))

	if s.deps.Limiter != nil {
		dec, err := s.deps.Limiter.Allow(r.Context(), tenant.ID, tenant.RPMLimit, tenant.RPMLimit)
		switch {
		case err != nil:
			if r.Context().Err() != nil {
				return outClientGone // client went away; nothing to write
			}
			s.deps.Metrics.LimiterDecision("unavailable")
			writeError(w, http.StatusServiceUnavailable, "limiter_unavailable", "rate limiter is unavailable")
			return outUnavailable
		case !dec.Allowed:
			s.deps.Metrics.LimiterDecision("denied")
			secs := int(math.Ceil(dec.RetryAfter.Seconds()))
			if secs < 1 {
				secs = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
			return outRateLimited
		case dec.Degraded:
			s.deps.Metrics.LimiterDecision("degraded_allowed")
		default:
			s.deps.Metrics.LimiterDecision("allowed")
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req upstream.ChatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "request body must be valid chat completion JSON")
		return outClientError
	}
	if req.Model == "" {
		writeError(w, http.StatusBadRequest, "invalid_request", "model is required")
		return outClientError
	}
	span.SetAttributes(semconv.GenAIRequestModel(req.Model))
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "messages must not be empty")
		return outClientError
	}
	if len(r.Header.Get("Idempotency-Key")) > maxIdempotencyKey {
		writeError(w, http.StatusBadRequest, "invalid_idempotency_key",
			fmt.Sprintf("Idempotency-Key must be at most %d bytes", maxIdempotencyKey))
		return outClientError
	}

	if s.deps.Budget == nil {
		return outcomeOf(s.serve(w, r, req))
	}
	return s.serveBudgeted(w, r, req, tenant.ID)
}

// serve runs the proxy, counting the request as an active stream meanwhile.
func (s *server) serve(w http.ResponseWriter, r *http.Request, req upstream.ChatRequest, opts ...proxy.ServeOption) proxy.Outcome {
	s.deps.Metrics.ActiveStreamStart()
	defer s.deps.Metrics.ActiveStreamEnd()
	var out proxy.Outcome
	if req.Stream {
		out = s.serveStream(w, r, req, opts...)
	} else {
		out = s.serveBuffered(w, r, req, opts...)
	}
	if errors.Is(out.Err, stream.ErrSlowClient) {
		s.deps.Metrics.SlowClientDisconnect()
	}
	if ct, ok := r.Context().Value(chatTraceKey{}).(*chatTrace); ok && out.Err != nil {
		if _, typ, ok := upstreamError(out.ErrKind); ok {
			ct.errType = typ
		}
	}
	return out
}

// serveBudgeted bounds max_tokens, reserves the request's maximum cost on the
// most expensive candidate deployment, serves it, then settles what it
// actually cost or releases the hold if nothing was produced.
func (s *server) serveBudgeted(w http.ResponseWriter, r *http.Request, req upstream.ChatRequest, tenantID string) string {
	cands := s.deps.Router.Candidates(req.Model)
	if len(cands) == 0 {
		writeError(w, http.StatusBadRequest, "model_not_found", "no deployment serves the requested model")
		return outClientError
	}
	inputTokens := budget.EstimateInputTokens(req.Messages)
	maxTokens := math.MaxInt
	var tooLong, badMax bool
	for _, d := range cands {
		n, err := budget.ClampMaxTokens(req.MaxTokens, d.MaxContext, inputTokens)
		switch {
		case errors.Is(err, budget.ErrPromptTooLong):
			tooLong = true
		case errors.Is(err, budget.ErrBadMaxTokens):
			badMax = true
		default:
			maxTokens = min(maxTokens, n)
		}
	}
	if tooLong {
		writeError(w, http.StatusBadRequest, "prompt_too_long", "the prompt does not fit the model context")
		return outClientError
	}
	if badMax {
		writeError(w, http.StatusBadRequest, "invalid_max_tokens", "max_tokens must be a positive integer")
		return outClientError
	}
	// Every deployment gets the smallest bound, so none can produce more than
	// was reserved.
	req.MaxTokens = &maxTokens
	var amount int64
	for _, d := range cands {
		amount = max(amount, budget.MaxCost(d, inputTokens, maxTokens))
	}

	res, err := s.deps.Budget.Reserve(r.Context(), budget.ReserveReq{
		RequestID:      uuid.New(),
		TenantID:       tenantID,
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
		Amount:         amount,
	})
	var dup *ledger.ErrDuplicate
	switch {
	case errors.As(err, &dup):
		writeDuplicate(w, dup.Existing)
		return outDuplicate
	case errors.Is(err, budget.ErrInsufficient):
		writeError(w, http.StatusPaymentRequired, "budget_exceeded", "the tenant budget cannot cover this request")
		return outBudgetExceed
	case err != nil:
		if r.Context().Err() != nil {
			return outClientGone // client went away
		}
		writeError(w, http.StatusServiceUnavailable, "budget_unavailable", "budget store is unavailable")
		return outUnavailable
	}
	s.deps.Metrics.Budget("reserved", amount)
	if ct, ok := r.Context().Value(chatTraceKey{}).(*chatTrace); ok {
		ct.requestID = res.RequestID.String()
	}

	// A restart or continuation grows this request's reservation first.
	extend := proxy.WithExtend(func(ctx context.Context, extra int64) error {
		if err := s.deps.Budget.Extend(ctx, res, extra); err != nil {
			return err
		}
		s.deps.Metrics.Budget("reserved", extra)
		return nil
	})
	out := s.serve(w, r, req, extend)

	// The client may be gone, or the server shutting down; the money still
	// has to be accounted for.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), settleTimeout)
	defer cancel()
	actual, providers, produced, estimated := settlement(cands, out.PerDeployment)
	if !produced {
		if err := s.deps.Budget.Release(ctx, res); err != nil {
			slog.Error("budget release failed", "request_id", res.RequestID, "tenant", tenantID, "err", err)
		} else {
			s.deps.Metrics.Budget("released", res.Amount)
		}
		return outcomeOf(out)
	}
	if estimated {
		// An estimate is an upper bound, usually above the token-priced
		// reservation. Capping it here keeps the over-reserve alarm for
		// provider-reported usage, where it means something is wrong.
		actual = min(actual, res.Amount)
	}
	if settled, err := s.deps.Budget.Settle(ctx, res, actual, providers); err != nil {
		slog.Error("budget settle failed", "request_id", res.RequestID, "tenant", tenantID, "err", err)
	} else {
		s.deps.Metrics.Budget("settled", settled)
	}
	return outcomeOf(out)
}

// settlement sums what every attempt that received upstream data cost on its
// own deployment. An attempt that reported no usage is charged its estimated
// input and the byte length of the text it received, both upper bounds on
// tokens. produced is false when no attempt produced output: release instead.
// estimated is true when any attempt's cost is such an estimate.
func settlement(cands []config.Deployment, used []proxy.DeploymentUsage) (actual int64, providers string, produced, estimated bool) {
	byName := make(map[string]config.Deployment, len(cands))
	for _, d := range cands {
		byName[d.Name] = d
	}
	var names []string
	for _, u := range used {
		d, ok := byName[u.Deployment]
		if !ok {
			continue
		}
		usage := u.Usage
		if usage == (upstream.Usage{}) {
			usage = upstream.Usage{PromptTokens: u.EstInputTokens, CompletionTokens: len(u.OutputText)}
			estimated = true
		}
		if u.Usage.CompletionTokens > 0 || u.OutputText != "" {
			produced = true
		}
		actual += budget.Actual(d, usage)
		names = append(names, d.Name)
	}
	return actual, strings.Join(names, ","), produced, estimated
}

// writeDuplicate answers a reused Idempotency-Key with the original request.
func writeDuplicate(w http.ResponseWriter, existing ledger.Row) {
	body, _ := json.Marshal(struct {
		Error     errorDetail `json:"error"`
		RequestID string      `json:"request_id"`
		Status    string      `json:"status"`
	}{
		Error:     errorDetail{Type: "duplicate_request", Message: "a request with this Idempotency-Key already exists"},
		RequestID: existing.RequestID.String(),
		Status:    existing.Status,
	})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusConflict)
	_, _ = w.Write(body)
}

func (s *server) serveStream(w http.ResponseWriter, r *http.Request, req upstream.ChatRequest, opts ...proxy.ServeOption) proxy.Outcome {
	sink := newSSESink(w, s.deps.WriteTimeout)
	out := s.deps.Proxy.Serve(r.Context(), req, sink, opts...)
	switch {
	case out.Err == nil:
		sink.done()
	case out.Flushed == 0 && !sink.started:
		s.writeOutcomeError(w, r, out)
	case errors.Is(out.Err, stream.ErrSlowClient):
		abortConn(w)
	default:
		if _, typ, ok := upstreamError(out.ErrKind); ok {
			s.logUpstreamError(r, out, typ)
			sink.errorFrame(typ, upstreamClientMessage(typ, out.Err))
		}
	}
	return out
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

func (s *server) serveBuffered(w http.ResponseWriter, r *http.Request, req upstream.ChatRequest, opts ...proxy.ServeOption) proxy.Outcome {
	sink := &bufferSink{}
	out := s.deps.Proxy.Serve(r.Context(), req, sink, opts...)
	if out.Err != nil {
		s.writeOutcomeError(w, r, out)
		return out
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
	return out
}

// writeOutcomeError reports a failure before anything reached the client.
func (s *server) writeOutcomeError(w http.ResponseWriter, r *http.Request, out proxy.Outcome) {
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
	s.logUpstreamError(r, out, typ)
	writeError(w, status, typ, upstreamClientMessage(typ, out.Err))
}

// logUpstreamError records the full upstream error, which the client only
// sees as a fixed message.
func (s *server) logUpstreamError(r *http.Request, out proxy.Outcome, typ string) {
	attrs := []any{"type", typ, "deployments", strings.Join(out.Deployments, ","), "attempts", out.Attempts, "err", out.Err}
	if ct, ok := r.Context().Value(chatTraceKey{}).(*chatTrace); ok && ct.requestID != "" {
		attrs = append(attrs, "request_id", ct.requestID)
	}
	if t, ok := TenantFrom(r.Context()); ok {
		attrs = append(attrs, "tenant", t.ID)
	}
	if sc := trace.SpanContextFromContext(r.Context()); sc.HasTraceID() {
		attrs = append(attrs, "trace_id", sc.TraceID().String())
	}
	slog.Warn("upstream request failed", attrs...)
}

func randomID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
