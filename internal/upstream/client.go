// Package upstream is the gateway's client for an OpenAI-style streaming
// chat-completions deployment. It sends one request, exposes the SSE response
// as a pull-based Stream of Chunks, and classifies failures so callers can
// decide between retrying, failing over and reporting to a circuit breaker.
package upstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/sse"
)

const (
	maxSSELine    = 1 << 20
	maxErrorBytes = 4 << 10
)

// Message is one chat message.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ChatRequest is the gateway-side request. The wire model and stream options
// are set by the client.
type ChatRequest struct {
	Model     string    `json:"model"`
	Messages  []Message `json:"messages"`
	Stream    bool      `json:"stream"`
	MaxTokens *int      `json:"max_tokens,omitempty"`
}

// Usage is the token accounting reported on the final chunk.
type Usage struct{ PromptTokens, CompletionTokens int }

// Chunk is one decoded SSE data frame.
type Chunk struct {
	Data  []byte // raw JSON payload of the `data:` line, forwarded as-is
	Text  string // choices[0].delta.content
	Usage *Usage // set on the chunk that carries usage
}

// Sentinel errors.
var (
	ErrFirstByteTimeout = errors.New("upstream: first byte timeout")
	ErrIdleTimeout      = errors.New("upstream: idle timeout")
	ErrDropped          = errors.New("upstream: stream ended without [DONE]")
)

// StatusError is returned for a non-2xx response.
type StatusError struct {
	Code       int
	RetryAfter time.Duration // zero when absent or unparsable
	Message    string
}

func (e *StatusError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("upstream: status %d", e.Code)
	}
	return fmt.Sprintf("upstream: status %d: %s", e.Code, e.Message)
}

// Kind is the failure category callers branch on.
type Kind int

const (
	KindNone Kind = iota
	KindRateLimited
	KindServer
	KindTimeout
	KindDropped
	KindMalformed
	KindCanceled
	KindClient
	// KindAuth is a 401 or 403: the provider refused the gateway's own
	// credential. It is the deployment's fault, not the request's.
	KindAuth
)

func (k Kind) String() string {
	switch k {
	case KindRateLimited:
		return "rate_limited"
	case KindServer:
		return "server"
	case KindTimeout:
		return "timeout"
	case KindDropped:
		return "dropped"
	case KindMalformed:
		return "malformed"
	case KindCanceled:
		return "canceled"
	case KindClient:
		return "client"
	case KindAuth:
		return "auth"
	}
	return "none"
}

// Classify maps an error from Stream or Next to a Kind. Anything it does not
// recognize, such as a refused connection, is treated as a server failure.
func Classify(err error) Kind {
	if err == nil {
		return KindNone
	}
	var se *StatusError
	switch {
	case errors.As(err, &se):
		switch {
		case se.Code == http.StatusTooManyRequests:
			return KindRateLimited
		case se.Code >= 500:
			return KindServer
		case se.Code == http.StatusUnauthorized, se.Code == http.StatusForbidden:
			return KindAuth
		default:
			return KindClient
		}
	case errors.Is(err, ErrFirstByteTimeout), errors.Is(err, ErrIdleTimeout):
		return KindTimeout
	case errors.Is(err, ErrDropped):
		return KindDropped
	case errors.Is(err, sse.ErrMalformed):
		return KindMalformed
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return KindCanceled
	}
	return KindServer
}

// Client calls deployments over HTTP.
type Client struct {
	hc        *http.Client
	firstByte time.Duration
	idle      time.Duration
}

// NewClient returns a Client. firstByte bounds connect, response headers and
// the first SSE event; idle bounds the wait for each later event. A zero
// duration disables that timeout.
func NewClient(hc *http.Client, firstByte, idle time.Duration) *Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	return &Client{hc: hc, firstByte: firstByte, idle: idle}
}

type wireRequest struct {
	Model         string        `json:"model"`
	Messages      []Message     `json:"messages"`
	Stream        bool          `json:"stream"`
	MaxTokens     *int          `json:"max_tokens,omitempty"`
	StreamOptions streamOptions `json:"stream_options"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// Stream sends req to d and returns once the first SSE event has arrived (or
// failed to). The caller must Close the returned Stream.
func (c *Client) Stream(ctx context.Context, d config.Deployment, req ChatRequest) (*Stream, error) {
	body, err := json.Marshal(wireRequest{
		Model:         d.UpstreamModel,
		Messages:      req.Messages,
		Stream:        true,
		MaxTokens:     req.MaxTokens,
		StreamOptions: streamOptions{IncludeUsage: true},
	})
	if err != nil {
		return nil, err
	}

	dctx, cancel := context.WithCancel(ctx)
	s := &Stream{parent: ctx, cancel: cancel, idle: c.idle}
	s.arm(c.firstByte, ErrFirstByteTimeout)

	url := strings.TrimRight(d.BaseURL, "/") + "/v1/chat/completions"
	hreq, err := http.NewRequestWithContext(dctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		s.Close()
		return nil, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("Accept", "text/event-stream")
	if key := d.APIKey.Reveal(); key != "" {
		hreq.Header.Set("Authorization", "Bearer "+key)
	}

	resp, err := c.hc.Do(hreq)
	if err != nil {
		err = s.mapErr(err)
		s.Close()
		return nil, err
	}
	s.body = resp.Body

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
		se := &StatusError{Code: resp.StatusCode, Message: strings.TrimSpace(string(msg))}
		if secs, perr := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After"))); perr == nil && secs > 0 {
			se.RetryAfter = time.Duration(secs) * time.Second
		}
		s.Close()
		return nil, se
	}

	s.rd = sse.NewReader(resp.Body, maxSSELine)
	first, err := s.read()
	if err != nil && err != io.EOF {
		s.Close()
		return nil, err
	}
	s.pending = &pendingResult{chunk: first, err: err}
	s.stopTimer()
	return s, nil
}

type pendingResult struct {
	chunk Chunk
	err   error
}

// Stream is a single in-flight upstream response. It is not safe for
// concurrent use except that Close may be called from any goroutine.
type Stream struct {
	parent context.Context
	cancel context.CancelFunc
	body   io.ReadCloser
	rd     *sse.Reader
	idle   time.Duration

	tmu   sync.Mutex
	timer *time.Timer
	fired atomic.Pointer[error]

	pending *pendingResult
	err     error // sticky terminal error

	closeOnce sync.Once
}

// arm starts (or restarts) the timer; when it fires it records which timeout
// elapsed and cancels the request context.
func (s *Stream) arm(d time.Duration, sentinel error) {
	if d <= 0 {
		return
	}
	fire := func() {
		s.fired.CompareAndSwap(nil, &sentinel)
		s.cancel()
	}
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if s.timer != nil {
		s.timer.Stop()
	}
	s.timer = time.AfterFunc(d, fire)
}

func (s *Stream) stopTimer() {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if s.timer != nil {
		s.timer.Stop()
	}
}

// mapErr translates a transport or read error: a caller cancellation wins,
// then a timer firing, then the error as is.
func (s *Stream) mapErr(err error) error {
	if cerr := s.parent.Err(); cerr != nil {
		return cerr
	}
	if p := s.fired.Load(); p != nil {
		return *p
	}
	return err
}

type wireChunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

// read pulls and decodes one event. It returns io.EOF after [DONE].
func (s *Stream) read() (Chunk, error) {
	ev, err := s.rd.Next()
	if err != nil {
		if cerr := s.mapErr(nil); cerr != nil {
			return Chunk{}, cerr
		}
		switch {
		case errors.Is(err, sse.ErrMalformed):
			return Chunk{}, err
		case err == io.EOF:
			return Chunk{}, fmt.Errorf("%w: body ended", ErrDropped)
		default:
			return Chunk{}, fmt.Errorf("%w: %v", ErrDropped, err)
		}
	}
	if ev.Name == "error" {
		return Chunk{}, fmt.Errorf("upstream: error event: %s", ev.Data)
	}
	if bytes.Equal(bytes.TrimSpace(ev.Data), []byte("[DONE]")) {
		return Chunk{}, io.EOF
	}
	var w wireChunk
	if err := json.Unmarshal(ev.Data, &w); err != nil {
		return Chunk{}, fmt.Errorf("%w: bad chunk json: %v", sse.ErrMalformed, err)
	}
	c := Chunk{Data: ev.Data}
	if len(w.Choices) > 0 {
		c.Text = w.Choices[0].Delta.Content
	}
	if w.Usage != nil {
		c.Usage = &Usage{PromptTokens: w.Usage.PromptTokens, CompletionTokens: w.Usage.CompletionTokens}
	}
	return c, nil
}

// Next returns the next chunk, io.EOF after [DONE], or a classified error.
// Errors are sticky.
func (s *Stream) Next() (Chunk, error) {
	if s.err != nil {
		return Chunk{}, s.err
	}
	if p := s.pending; p != nil {
		s.pending = nil
		if p.err != nil {
			s.err = p.err
		}
		return p.chunk, p.err
	}
	if cerr := s.parent.Err(); cerr != nil {
		s.err = cerr
		return Chunk{}, cerr
	}
	s.arm(s.idle, ErrIdleTimeout)
	c, err := s.read()
	s.stopTimer()
	if err != nil {
		s.err = err
		return Chunk{}, err
	}
	return c, nil
}

// Close releases the connection and stops timers. It is idempotent.
func (s *Stream) Close() {
	s.closeOnce.Do(func() {
		s.stopTimer()
		s.cancel()
		if s.body != nil {
			_ = s.body.Close()
		}
	})
}
