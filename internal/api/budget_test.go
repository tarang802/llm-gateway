//go:build integration

package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/testenv"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// Pricing for the budget tests. The request body is one user message "hi":
//
//	est_input_tokens = len("hi") + 8 = 10
//	max_tokens       = 10 (requested; below max_context - 10 = 990, so kept)
//	max_cost = ceil(10 × 1000 / 1000) + ceil(10 × 29000 / 1000) = 10 + 290 = 300 µ$
//
// The fake reports prompt_tokens = ceil(2/4) = 1 and streams exactly
// max_tokens = 10 tokens, so each completed request settles at
// ceil(1 × 1000 / 1000) + 290 = 291 µ$.
const (
	g1PriceIn    = 1000
	g1PriceOut   = 29000
	g1Body       = `{"model":"gpt-small","stream":true,"max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`
	g1MaxCost    = 300
	g1Settle     = 291
	g1Budget     = 10_000
	g1Concurrent = 200
)

type budgetEnv struct {
	store  *ledger.Store
	rdb    *redis.Client
	fp     *fakeprovider.Provider
	gw     *httptest.Server
	h      http.Handler // the gateway handler gw serves
	m      *budget.Manager
	tenant ledger.Tenant
	key    string
}

func newBudgetEnv(t *testing.T, fpOpts fakeprovider.Options, budgetMicro int64, reservationOn bool, maxContext int) budgetEnv {
	t.Helper()
	fp := fakeprovider.New(fpOpts)
	e := newBudgetEnvFor(t, fp, budgetMicro, reservationOn, maxContext)
	e.fp = fp
	return e
}

// newBudgetEnvFor serves the gateway in front of an arbitrary upstream handler.
func newBudgetEnvFor(t *testing.T, upstreamHandler http.Handler, budgetMicro int64, reservationOn bool, maxContext int) budgetEnv {
	t.Helper()
	store := testenv.Postgres(t)
	rdb := testenv.Redis(t)
	tn, key := testenv.Tenant(t, store, budgetMicro, 100000)
	up := httptest.NewServer(upstreamHandler)
	t.Cleanup(up.Close)
	ds := []config.Deployment{{
		Name: "fake", Adapter: "openai", BaseURL: up.URL, Model: "gpt-small", UpstreamModel: "gpt-small",
		Weight: 1, PriceIn: g1PriceIn, PriceOut: g1PriceOut, MaxContext: maxContext,
	}}
	rt := router.New(ds, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(1)), router.Weighted)
	p := proxy.New(proxy.Deps{
		Client: upstream.NewClient(&http.Client{}, 10*time.Second, 10*time.Second),
		Router: rt,
	}, proxy.Options{ChanSize: 64})
	m := budget.NewManager(store, rdb, 2*time.Minute, reservationOn)
	h := api.NewServer(api.Deps{
		Proxy: p, Router: rt, WriteTimeout: 5 * time.Second,
		Auth: auth.New(store, 30*time.Second, time.Now), Budget: m,
	})
	gw := httptest.NewServer(h)
	t.Cleanup(gw.Close)
	return budgetEnv{store: store, rdb: rdb, gw: gw, h: h, m: m, tenant: tn, key: key}
}

func (e budgetEnv) post(t *testing.T, body, idemKey string) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequest("POST", e.gw.URL+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+e.key)
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	return http.DefaultClient.Do(req)
}

type ledgerSummary struct {
	rows     int
	byStatus map[string]int
	settled  int64
}

func (e budgetEnv) ledger(t *testing.T) ledgerSummary {
	t.Helper()
	rows, err := e.store.Pool().Query(context.Background(),
		`select status, count(*), coalesce(sum(settled_micro_usd), 0)::bigint from ledger where tenant_id = $1 group by status`, e.tenant.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	s := ledgerSummary{byStatus: map[string]int{}}
	for rows.Next() {
		var st string
		var n int
		var sum int64
		if err := rows.Scan(&st, &n, &sum); err != nil {
			t.Fatal(err)
		}
		s.rows += n
		s.byStatus[st] = n
		s.settled += sum
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return s
}

func (e budgetEnv) redisBudget(t *testing.T) int64 {
	t.Helper()
	v, err := e.rdb.Get(context.Background(), "budget:"+e.tenant.ID).Int64()
	if err != nil {
		t.Fatalf("GET budget:%s: %v", e.tenant.ID, err)
	}
	return v
}

func (e budgetEnv) remaining(t *testing.T) int64 {
	t.Helper()
	rem, err := e.store.Remaining(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return rem[e.tenant.ID]
}

// fire sends n concurrent g1Body requests and counts responses by status.
func (e budgetEnv) fire(t *testing.T, n int, idemKey string) map[int]int {
	t.Helper()
	var mu sync.Mutex
	codes := map[int]int{}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := e.post(t, g1Body, idemKey)
			if err != nil {
				t.Errorf("post: %v", err)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body) // read the whole stream so settle runs
			resp.Body.Close()
			mu.Lock()
			codes[resp.StatusCode]++
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	return codes
}

// waitSettled waits until no row is still reserved: the handler settles after
// the last byte is written, so the client can finish slightly earlier.
func (e budgetEnv) waitSettled(t *testing.T) ledgerSummary {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		s := e.ledger(t)
		if s.byStatus["reserved"] == 0 {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("rows still reserved after 10s: %+v", s.byStatus)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestSpendNeverExceedsBudget(t *testing.T) {
	// 100 tokens/s: each request streams for ~90ms, so the 200 overlap.
	e := newBudgetEnv(t, fakeprovider.Options{TokensPerSec: 100}, g1Budget, true, 1000)
	codes := e.fire(t, g1Concurrent, "")
	s := e.waitSettled(t)
	t.Logf("G1 reservation on: responses %v, ledger %v, settled %d µ$ of %d", codes, s.byStatus, s.settled, g1Budget)

	if s.settled > g1Budget {
		t.Fatalf("settled %d µ$ exceeds the %d µ$ budget", s.settled, g1Budget)
	}
	if codes[200]+codes[402] != g1Concurrent {
		t.Fatalf("responses %v: want only 200 and 402", codes)
	}
	if codes[402] == 0 {
		t.Fatalf("no request was rejected: %v (the test did not exhaust the budget)", codes)
	}
	if s.byStatus["settled"] != codes[200] || s.rows != codes[200] {
		t.Fatalf("ledger %v, want %d settled rows and no others", s.byStatus, codes[200])
	}
	if s.settled != int64(codes[200])*g1Settle {
		t.Fatalf("settled %d, want %d × %d", s.settled, codes[200], g1Settle)
	}
	if got, want := e.redisBudget(t), e.remaining(t); got != want || want != g1Budget-s.settled {
		t.Fatalf("redis budget %d, postgres remaining %d, want both %d", got, want, g1Budget-s.settled)
	}
}

func TestOvershootWithoutReservation(t *testing.T) {
	e := newBudgetEnv(t, fakeprovider.Options{TokensPerSec: 100}, g1Budget, false, 1000)
	codes := e.fire(t, g1Concurrent, "")
	s := e.waitSettled(t)
	overshoot := s.settled - g1Budget
	t.Logf("reservation off: responses %v, settled %d µ$ of %d, overshoot %d µ$ (%d%%), redis %d",
		codes, s.settled, g1Budget, overshoot, overshoot*100/g1Budget, e.redisBudget(t))
	if s.settled <= g1Budget {
		t.Fatalf("settled %d ≤ budget %d: check-then-spend did not overshoot, the experiment measures nothing", s.settled, g1Budget)
	}
}

func TestIdempotencyChargesOnce(t *testing.T) {
	e := newBudgetEnv(t, fakeprovider.Options{TokensPerSec: 100}, g1Budget, true, 1000)
	var mu sync.Mutex
	codes := map[int]int{}
	var dupIDs []string
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := e.post(t, g1Body, "idem-42")
			if err != nil {
				t.Errorf("post: %v", err)
				return
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			mu.Lock()
			defer mu.Unlock()
			codes[resp.StatusCode]++
			if resp.StatusCode == http.StatusConflict {
				var b struct {
					Error struct {
						Type string `json:"type"`
					} `json:"error"`
					RequestID string `json:"request_id"`
					Status    string `json:"status"`
				}
				if err := json.Unmarshal(body, &b); err != nil || b.Error.Type != "duplicate_request" || b.RequestID == "" || b.Status == "" {
					t.Errorf("409 body %s: want duplicate_request with request_id and status", body)
				}
				dupIDs = append(dupIDs, b.RequestID)
			}
		}()
	}
	close(start)
	wg.Wait()
	s := e.waitSettled(t)

	if codes[200] != 1 || codes[409] != 19 {
		t.Fatalf("responses %v, want 1×200 and 19×409", codes)
	}
	if n := e.fp.Stats().Requests; n != 1 {
		t.Fatalf("upstream saw %d requests, want 1", n)
	}
	if s.rows != 1 || s.byStatus["settled"] != 1 || s.settled != g1Settle {
		t.Fatalf("ledger %+v, want one settled row of %d", s, g1Settle)
	}
	var id string
	if err := e.store.Pool().QueryRow(context.Background(), `select request_id::text from ledger`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	for _, d := range dupIDs {
		if d != id {
			t.Fatalf("409 named request %s, want the original %s", d, id)
		}
	}
	if got, want := e.redisBudget(t), e.remaining(t); got != want || want != g1Budget-g1Settle {
		t.Fatalf("redis %d, remaining %d, want %d", got, want, g1Budget-g1Settle)
	}
}

func (e budgetEnv) expect400(t *testing.T, body, typ string) {
	t.Helper()
	resp, err := e.post(t, body, "")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 400 || errType(t, resp) != typ {
		t.Fatalf("status %d, want 400 %s", resp.StatusCode, typ)
	}
	if s := e.ledger(t); s.rows != 0 {
		t.Fatalf("%d ledger rows after a rejected request, want 0", s.rows)
	}
	if n := e.fp.Stats().Requests; n != 0 {
		t.Fatalf("upstream saw %d requests, want 0", n)
	}
}

func TestPromptTooLong(t *testing.T) {
	e := newBudgetEnv(t, fakeprovider.Options{}, g1Budget, true, 50)
	// 42 bytes + 8 overhead = 50 estimated tokens = max_context.
	body := fmt.Sprintf(`{"model":"gpt-small","stream":true,"messages":[{"role":"user","content":%q}]}`, strings.Repeat("a", 42))
	e.expect400(t, body, "prompt_too_long")
}

func TestZeroMaxTokens(t *testing.T) {
	e := newBudgetEnv(t, fakeprovider.Options{}, g1Budget, true, 1000)
	e.expect400(t, `{"model":"gpt-small","stream":true,"max_tokens":0,"messages":[{"role":"user","content":"hi"}]}`, "invalid_max_tokens")
	e.expect400(t, `{"model":"gpt-small","stream":true,"max_tokens":-5,"messages":[{"role":"user","content":"hi"}]}`, "invalid_max_tokens")
}

func TestUnknownModelNoReservation(t *testing.T) {
	e := newBudgetEnv(t, fakeprovider.Options{}, g1Budget, true, 1000)
	e.expect400(t, `{"model":"nope","stream":true,"messages":[{"role":"user","content":"hi"}]}`, "model_not_found")
}

func TestBudgetExceeded402(t *testing.T) {
	e := newBudgetEnv(t, fakeprovider.Options{}, g1MaxCost-1, true, 1000)
	resp, err := e.post(t, g1Body, "")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPaymentRequired || errType(t, resp) != "budget_exceeded" {
		t.Fatalf("status %d, want 402 budget_exceeded", resp.StatusCode)
	}
	if n := e.fp.Stats().Requests; n != 0 {
		t.Fatalf("upstream saw %d requests, want 0", n)
	}
}

func TestMaxTokensClampedUpstream(t *testing.T) {
	// No max_tokens: clamped to max_context - estimate = 30 - 10 = 20, so the
	// fake streams 20 tokens and the reservation covers exactly that.
	e := newBudgetEnv(t, fakeprovider.Options{}, g1Budget, true, 30)
	resp, err := e.post(t, `{"model":"gpt-small","stream":true,"messages":[{"role":"user","content":"hi"}]}`, "")
	if err != nil {
		t.Fatal(err)
	}
	frames := readFrames(t, resp.Body)
	resp.Body.Close()
	var text strings.Builder
	for _, f := range frames {
		if f.data != "[DONE]" && f.name == "" {
			text.WriteString(contentOf(t, f.data))
		}
	}
	if text.String() != tokens(20) {
		t.Fatalf("got %q, want 20 tokens", text.String())
	}
	s := e.waitSettled(t)
	// ceil(1×1000/1000) + ceil(20×29000/1000) = 1 + 580.
	if s.settled != 581 {
		t.Fatalf("settled %d, want 581", s.settled)
	}
}

func TestEmptyStreamReleased(t *testing.T) {
	// The fake's empty completion (a zero-usage chunk, then [DONE]) and an
	// upstream that sends nothing but [DONE]: both produce no output, so the
	// reservation is released, and both still answer as an SSE stream.
	bareDone := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	})
	for name, h := range map[string]http.Handler{
		"fake empty": fakeprovider.New(fakeprovider.Options{Empty: true}),
		"bare done":  bareDone,
	} {
		t.Run(name, func(t *testing.T) {
			e := newBudgetEnvFor(t, h, g1Budget, true, 1000)
			resp, err := e.post(t, g1Body, "")
			if err != nil {
				t.Fatal(err)
			}
			frames := readFrames(t, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("status %d, want 200", resp.StatusCode)
			}
			if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
				t.Fatalf("Content-Type %q, want text/event-stream", ct)
			}
			if len(frames) == 0 || frames[len(frames)-1].data != "[DONE]" {
				t.Fatalf("frames %+v, want a final [DONE]", frames)
			}
			s := e.waitSettled(t)
			if s.rows != 1 || s.byStatus["released"] != 1 {
				t.Fatalf("ledger %+v, want one released row", s.byStatus)
			}
			if got := e.redisBudget(t); got != g1Budget {
				t.Fatalf("redis budget %d, want unchanged %d", got, g1Budget)
			}
			if got := e.remaining(t); got != g1Budget {
				t.Fatalf("remaining %d, want %d", got, g1Budget)
			}
		})
	}
}

// A stream without a usage chunk is settled on an estimate (input estimate
// plus output bytes) that usually exceeds the token-priced reservation. That
// is not an over-reserve: only provider-reported usage may count as one.
func TestEstimatedSettleIsNotOverReserve(t *testing.T) {
	noUsage := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; i < 10; i++ {
			fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"word%04d \"}}]}\n\n", i)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	})
	e := newBudgetEnvFor(t, noUsage, g1Budget, true, 1000)
	resp, err := e.post(t, g1Body, "")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if n := e.m.OverReserveCount(); n != 0 {
		t.Fatalf("OverReserveCount = %d, want 0 for an estimated settle", n)
	}
	got := e.ledger(t)
	if got.byStatus["settled"] != 1 || got.settled != g1MaxCost {
		t.Fatalf("ledger = %+v, want one row settled at the reservation (%d)", got, g1MaxCost)
	}
}
