// Package fakeprovider is a deterministic test double for an OpenAI-style
// streaming chat-completions provider. It emits numbered tokens at a
// configurable rate and can inject latency, 429/5xx responses, mid-stream
// connection drops, garbled frames, and empty completions, so gateway tests
// and failover experiments are reproducible.
package fakeprovider

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tarang802/llm-gateway/internal/sse"
)

const defaultMaxTokens = 16

// Options configures fault and pacing behavior. The zero value streams
// instantly with no faults.
type Options struct {
	Latency      time.Duration // delay before the response headers
	TokensPerSec float64       // <= 0 means no delay between tokens
	Rate429      float64       // probability of a 429 response
	Rate5xx      float64       // probability of a 503 response (after the 429 draw)
	DropAfterK   int           // > 0: abort the connection after k content chunks
	Garble       bool          // replace one data frame with invalid SSE
	Empty        bool          // zero-usage chunk and [DONE], no content
	Seed         int64
	RetryAfter   time.Duration // Retry-After on 429 when > 0

	// ContinueOverlap > 0: when the request ends with an assistant message
	// (a continuation), first re-emit its last ContinueOverlap tokens, the
	// overlap a splice has to remove. The re-emitted tokens count toward
	// max_tokens, as they would for a real model.
	ContinueOverlap int
	// RestartNumbering: when continuing, number from tok0001 again, like a
	// model that restates its answer from the beginning.
	RestartNumbering bool
}

// Stats is a snapshot of provider counters.
type Stats struct {
	Requests          int64
	Completed         int64
	Dropped           int64
	TokensAfterCancel int64
	// LastCancelAt is the wall-clock time the generator first observed the
	// request context done for the most recent canceled request.
	LastCancelAt time.Time
}

// Provider is an http.Handler serving POST /v1/chat/completions.
type Provider struct {
	opts atomic.Pointer[Options]

	rngMu sync.Mutex
	rng   *rand.Rand

	seq atomic.Int64

	mu    sync.Mutex
	stats Stats
}

// New returns a Provider using opts.
func New(opts Options) *Provider {
	p := &Provider{rng: rand.New(rand.NewSource(opts.Seed))}
	p.opts.Store(&opts)
	return p
}

// SetOptions atomically replaces the options. The RNG seed is not reseeded.
func (p *Provider) SetOptions(opts Options) { p.opts.Store(&opts) }

// Stats returns a copy of the counters.
func (p *Provider) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

func (p *Provider) update(f func(*Stats)) {
	p.mu.Lock()
	f(&p.stats)
	p.mu.Unlock()
}

func (p *Provider) roll() float64 {
	p.rngMu.Lock()
	defer p.rngMu.Unlock()
	return p.rng.Float64()
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type request struct {
	Model     string    `json:"model"`
	Messages  []message `json:"messages"`
	Stream    bool      `json:"stream"`
	MaxTokens *int      `json:"max_tokens"`
}

func writeError(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"type": typ, "message": msg}})
}

// ServeHTTP implements http.Handler.
func (p *Provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
		http.NotFound(w, r)
		return
	}
	p.update(func(s *Stats) { s.Requests++ })
	opts := *p.opts.Load()

	var req request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid JSON body")
		return
	}
	if !req.Stream {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "only stream:true is supported")
		return
	}

	if opts.Latency > 0 {
		t := time.NewTimer(opts.Latency)
		select {
		case <-t.C:
		case <-r.Context().Done():
			t.Stop()
			p.update(func(s *Stats) { s.LastCancelAt = time.Now() })
			return
		}
	}

	if opts.Rate429 > 0 && p.roll() < opts.Rate429 {
		if opts.RetryAfter > 0 {
			secs := int((opts.RetryAfter + time.Second - 1) / time.Second)
			w.Header().Set("Retry-After", strconv.Itoa(secs))
		}
		writeError(w, http.StatusTooManyRequests, "rate_limit_error", "rate limited")
		return
	}
	if opts.Rate5xx > 0 && p.roll() < opts.Rate5xx {
		writeError(w, http.StatusServiceUnavailable, "server_error", "service unavailable")
		return
	}

	p.stream(w, r, &req, opts)
}

func (p *Provider) stream(w http.ResponseWriter, r *http.Request, req *request, opts Options) {
	count := defaultMaxTokens
	if req.MaxTokens != nil && *req.MaxTokens > 0 {
		count = *req.MaxTokens
	}
	if opts.Empty {
		count = 0
	}
	start := 0
	if n := len(req.Messages); n > 0 && req.Messages[n-1].Role == "assistant" {
		start = strings.Count(req.Messages[n-1].Content, "tok")
		switch {
		case opts.RestartNumbering:
			start = 0
		case opts.ContinueOverlap > 0:
			start = max(start-opts.ContinueOverlap, 0)
		}
	}
	promptBytes := 0
	for _, m := range req.Messages {
		promptBytes += len(m.Content)
	}
	prompt := (promptBytes + 3) / 4

	id := fmt.Sprintf("fake-%d", p.seq.Add(1))
	created := time.Now().Unix()
	frame := func(choices string, usage string) []byte {
		return []byte(fmt.Sprintf(`{"id":%q,"object":"chat.completion.chunk","created":%d,"model":%q,"choices":%s%s}`,
			id, created, req.Model, choices, usage))
	}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	sw := sse.NewWriter(w)
	if sw.Flush() != nil {
		p.canceled()
		return
	}

	var tick *time.Ticker
	if opts.TokensPerSec > 0 && count > 0 {
		tick = time.NewTicker(time.Duration(float64(time.Second) / opts.TokensPerSec))
		defer tick.Stop()
	}

	ctx := r.Context()
	garbleAt := 1
	if count < 2 {
		garbleAt = 0
	}
	for i := 0; i < count; i++ {
		if opts.DropAfterK > 0 && i == opts.DropAfterK {
			p.update(func(s *Stats) { s.Dropped++ })
			panic(http.ErrAbortHandler)
		}
		if tick != nil && i > 0 {
			select {
			case <-tick.C:
			case <-ctx.Done():
				p.canceled()
				return
			}
		}
		if ctx.Err() != nil {
			p.canceled()
			return
		}
		text := fmt.Sprintf("tok%04d ", start+i+1)
		var err error
		if opts.Garble && i == garbleAt {
			_, err = w.Write([]byte("garbage-not-sse\n\n"))
			if err == nil {
				err = sw.Flush()
			}
		} else {
			content, _ := json.Marshal(text)
			err = sw.WriteData(frame(`[{"index":0,"delta":{"content":`+string(content)+`},"finish_reason":null}]`, ""))
			if err == nil {
				err = sw.Flush()
			}
		}
		if err != nil {
			p.canceled()
			return
		}
	}
	if opts.DropAfterK > 0 && opts.DropAfterK == count {
		p.update(func(s *Stats) { s.Dropped++ })
		panic(http.ErrAbortHandler)
	}

	usage := fmt.Sprintf(`,"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}`, prompt, count, prompt+count)
	if count > 0 {
		if sw.WriteData(frame(`[{"index":0,"delta":{},"finish_reason":"stop"}]`, "")) != nil || sw.Flush() != nil {
			p.canceled()
			return
		}
	}
	if sw.WriteData(frame(`[]`, usage)) != nil || sw.Flush() != nil ||
		sw.WriteDone() != nil || sw.Flush() != nil {
		p.canceled()
		return
	}
	p.update(func(s *Stats) { s.Completed++ })
}

// canceled records that the generator observed the client going away. The
// generator stops immediately, so no tokens are produced after cancellation
// and TokensAfterCancel is not incremented.
func (p *Provider) canceled() {
	p.update(func(s *Stats) { s.LastCancelAt = time.Now() })
}
