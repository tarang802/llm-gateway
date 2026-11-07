# llm-gateway Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Go gateway with one OpenAI-style streaming endpoint in front of several deployments, with routing, circuit breakers, rate limits, spending budgets, and four mid-stream failover strategies, plus the experiments that measure them.

**Architecture:** `cmd/gateway` wires small `internal/` packages: `sse` (codec), `upstream` (OpenAI-style client), `stream` (bounded pump), `breaker`, `router`, `retry`, `proxy` (attempt orchestration and failover), `limiter` (Redis Lua), `ledger` (Postgres), `budget`, `reconciler`, `api` (HTTP). `cmd/fakeprovider` drives every test.

**Tech Stack:** Go 1.22+, `net/http`, `github.com/redis/go-redis/v9`, `github.com/jackc/pgx/v5`, `github.com/prometheus/client_golang`, `gopkg.in/yaml.v3`, `github.com/google/uuid`, Docker Compose (Redis 7, Postgres 16, Toxiproxy), k6.

**Spec:** `docs/design.md`

## Global Constraints

- Module path `github.com/tarang802/llm-gateway`; `go 1.22` in `go.mod`.
- No gateway library (LiteLLM or similar). Limiter, breaker, router, ledger, stream proxy are handwritten.
- All money is `int64` micro-USD. No `float64` in any money path (ratios in retry budget are fine).
- Prices are micro-USD per 1,000 tokens; cost rounding is `ceil` per term.
- One dialect: OpenAI chat-completions SSE. Final frame `data: [DONE]`; in-stream failure is `event: error` + `data: {"error":{"type":"...","message":"..."}}` and no `[DONE]`.
- Postgres is the source of truth; Redis keys must be rebuildable from it.
- Unit tests: `go test ./...`. Integration tests: `go test -tags integration ./...` with `deploy/docker-compose.yml` up and `REDIS_URL`, `DATABASE_URL`, `TOXIPROXY_URL` set (helper in `internal/testenv` fails the test with a clear message if missing).
- Every test is race-clean: CI and local runs use `-race`.
- Commits: conventional-commit messages describing the feature, author tarang802, no milestone/phase wording, no co-author line.
- Defaults (from spec): channel size 64, write timeout 10s, breaker cooldown 10s, half-open probes 3, retry ratio 0.2 over 10s window with floor 3/s, backoff base 50ms cap 1s, hold-back N 8, splice overlap bound 200 chars, reconciler every 30s.

## Review Focus

1. `stream: false` requests — must go through the same routing, budget and failover as streaming, returning one JSON body. Test in Task 5.
2. Unknown model name — 400 `model_not_found` before any reservation, not 503. Test in Task 7.
3. Prompt longer than every candidate's `max_context`, or `max_tokens ≤ 0` — 400 before reservation, nothing charged. Test in Task 12.
4. Client disconnects while the gateway is sleeping in retry backoff — no further upstream call, reservation released. Test in Task 9.
5. Upstream returns `[DONE]` with zero content chunks and no usage — reservation released, not settled at zero-with-row-left-reserved. Test in Task 12.

---

## File Structure

```
go.mod, Makefile, .gitignore, README.md, deployments.example.yaml
deploy/docker-compose.yml, deploy/toxiproxy.json
cmd/gateway/main.go               wiring, flags/env, graceful shutdown
cmd/fakeprovider/main.go          flags -> fakeprovider.Options, ListenAndServe
internal/config/config.go         Deployment, Settings, Load, FromEnv
internal/sse/{reader,writer}.go   frame parsing / writing
internal/fakeprovider/handler.go  in-process fake provider
internal/upstream/client.go       Stream(), error classification
internal/stream/pump.go           bounded channel, write deadline
internal/breaker/breaker.go       state machine
internal/router/router.go         weighted pick, EWMA
internal/retry/{budget,backoff}.go
internal/proxy/proxy.go           attempts, retries, strategies A–D
internal/proxy/splice.go          overlap removal
internal/api/{server,chat,admin,errors}.go
internal/auth/auth.go
internal/ledger/{store.go,migrations/001_init.sql}
internal/limiter/{limiter.go,bucket.lua,local.go}
internal/budget/{cost.go,manager.go,reserve.lua,refund.lua}
internal/reconciler/reconciler.go
internal/metrics/metrics.go
internal/testenv/testenv.go       integration helpers (Redis/PG/Toxiproxy, seed tenant)
experiments/k6/*.js, experiments/cmd/<name>/main.go, experiments/results/*.md
```

## Shared types (defined in Task 1–4, used everywhere)

```go
// internal/config
type Deployment struct {
    Name, Adapter, BaseURL, Model, UpstreamModel string
    Weight     int
    PriceIn    int64 // micro-USD / 1k tokens
    PriceOut   int64
    MaxContext int
}

// internal/upstream
type Message struct{ Role, Content string }
type ChatRequest struct {
    Model     string    `json:"model"`
    Messages  []Message `json:"messages"`
    Stream    bool      `json:"stream"`
    MaxTokens *int      `json:"max_tokens,omitempty"`
}
type Usage struct{ PromptTokens, CompletionTokens int }
type Chunk struct {
    Data  []byte // raw JSON payload of the `data:` line, forwarded as-is
    Text  string // choices[0].delta.content
    Usage *Usage // set on the chunk that carries usage
}
```

---

### Task 1: Project scaffold and deployment config

**Files:**
- Create: `go.mod`, `Makefile`, `.gitignore`, `deployments.example.yaml`, `deploy/docker-compose.yml`, `internal/config/config.go`
- Test: `internal/config/config_test.go`

**Interfaces:**
- Produces: `config.Load(path string) ([]Deployment, error)`; `config.Settings` struct and `config.FromEnv() (Settings, error)` with fields `ListenAddr, RedisURL, DatabaseURL, AdminToken, DeploymentsPath string; Strategy string ("A"|"B"|"C"|"D"); HoldBackN, ChanSize, Instances int; WriteTimeout, FirstByteTimeout, IdleTimeout, ReservationTTL time.Duration; LimiterMode string ("fail_open"|"fail_closed"|"local_fraction"); Reservation bool; RetryRatio float64; RetryFloor int`, defaults from Global Constraints.
- `docker-compose.yml`: `redis:7` on 6379, `postgres:16` on 5432 (db/user/pass `gateway`), `ghcr.io/shopify/toxiproxy` on 8474 with a `redis` proxy listening 26379 → redis:6379.
- `Makefile` targets: `test` (`go test -race ./...`), `itest` (`go test -race -tags integration ./...`), `up`, `down`, `fake`.

- [ ] **Step 1: Write failing tests** `TestLoadValid` (example file loads 2 deployments, `PriceIn == 150`), `TestLoadRejects` table: weight ≤ 0, negative price, empty name, duplicate name, `max_context ≤ 0`, unknown adapter (only `openai` allowed) → each returns an error naming the field. `TestFromEnvDefaults` asserts `ChanSize == 64`, `WriteTimeout == 10*time.Second`, `Strategy == "A"`, `Reservation == true`.
- [ ] **Step 2:** `go test ./internal/config/` → FAIL (package missing).
- [ ] **Step 3:** Implement `Load` (yaml.v3, `UpstreamModel` defaults to `Model`) and `FromEnv` (env names `GATEWAY_LISTEN`, `REDIS_URL`, `DATABASE_URL`, `ADMIN_TOKEN`, `DEPLOYMENTS`, `FAILOVER_STRATEGY`, `HOLD_BACK_N`, `STREAM_CHAN_SIZE`, `GATEWAY_INSTANCES`, `WRITE_TIMEOUT`, `FIRST_BYTE_TIMEOUT`, `IDLE_TIMEOUT`, `RESERVATION_TTL`, `LIMITER_MODE`, `BUDGET_RESERVATION`, `RETRY_RATIO`, `RETRY_FLOOR`).
- [ ] **Step 4:** `go test ./internal/config/` → PASS; `docker compose -f deploy/docker-compose.yml config` → valid.
- [ ] **Step 5:** Commit `feat: add deployment config and local stack`.

### Task 2: SSE codec

**Files:** Create `internal/sse/reader.go`, `internal/sse/writer.go`; Test `internal/sse/sse_test.go`

**Interfaces:**
- Produces: `type Event struct{ Name string; Data []byte }`; `sse.NewReader(r io.Reader, maxLine int) *Reader`; `(*Reader).Next() (Event, error)` returning `io.EOF` at clean end, `sse.ErrMalformed` for a line exceeding `maxLine` or a non-`field: value` line that is not a comment; `sse.NewWriter(w http.ResponseWriter) *Writer`; `(*Writer).WriteData(data []byte) error`, `WriteEvent(name string, data []byte) error`, `WriteDone() error`, `Flush() error` (via `http.ResponseController`), `SetWriteDeadline(t time.Time) error`.

- [ ] **Step 1: Tests:** `TestReaderMultiLineData` (`data: a\ndata: b\n\n` → `Data == "a\nb"`), `TestReaderCRLF`, `TestReaderComment` (`: ping` skipped), `TestReaderEventName`, `TestReaderMalformed` (`garbage\n\n` → `ErrMalformed`), `TestReaderLongLine` (> maxLine → `ErrMalformed`), `TestWriterFormat` (httptest recorder body equals `data: {"x":1}\n\n` then `data: [DONE]\n\n`; `WriteEvent("error", …)` gives `event: error\ndata: …\n\n`).
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** Implement with `bufio.Reader.ReadSlice` bounded by `maxLine`.
- [ ] **Step 4:** `go test -race ./internal/sse/` → PASS.
- [ ] **Step 5:** Commit `feat: add SSE reader and writer`.

### Task 3: Fake provider

**Files:** Create `internal/fakeprovider/handler.go`, `cmd/fakeprovider/main.go`; Test `internal/fakeprovider/handler_test.go`

**Interfaces:**
- Produces: `type Options struct{ Latency time.Duration; TokensPerSec float64; Rate429, Rate5xx float64; DropAfterK int; Garble bool; Empty bool; Seed int64; RetryAfter time.Duration }` (`Empty`: send a zero-usage chunk and `[DONE]` with no content); `fakeprovider.New(opts Options) *Provider`; `(*Provider).ServeHTTP` on `POST /v1/chat/completions`; counters `(*Provider).Stats() Stats` with `Requests, Completed, Dropped, TokensAfterCancel int64` and `SetOptions(Options)` (atomic swap, so tests can flip faults at runtime).
- Token text: `fmt.Sprintf("tok%04d ", i+1)`, one per chunk, `i` from 0. Count = `max_tokens` (default 16). If the request's last message is role `assistant`, continue numbering from the count of `tok` tokens already in it (needed by strategy C).
- Final content chunk is followed by a chunk with `usage` (`prompt_tokens` = UTF-8 bytes of all content ÷ 4 rounded up, `completion_tokens` = tokens sent), then `[DONE]`.
- 429 responses carry `Retry-After` seconds when `RetryAfter > 0`.
- `TokensAfterCancel`: tokens the generator produced after `r.Context()` was done (generator keeps ticking up to 5 more ticks to measure, then stops).

- [ ] **Step 1: Tests:** `TestStreamsNumberedTokens` (max_tokens 5 → texts `tok0001 `…`tok0005 `, usage `CompletionTokens == 5`, ends `[DONE]`), `TestDropAfterK` (k=3 → 3 chunks then connection ends without `[DONE]`), `TestRate429` (rate 1 → status 429 with `Retry-After: 2`), `TestRate5xx`, `TestGarble` (at least one frame fails `sse.Reader` with `ErrMalformed`), `TestContinuesNumbering` (assistant prefix `tok0001 tok0002 ` → first new token `tok0003 `), `TestCountsTokensAfterCancel` (cancel client after 2 chunks at 50 tok/s → `TokensAfterCancel == 0` because generator stops within a tick; assert ≤ 1).
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** Implement; `math/rand` seeded from `Seed` behind a mutex; `cmd/fakeprovider` maps flags `--addr --latency --tokens-per-sec --429-rate --5xx-rate --drop-after-k --garble --empty --seed --retry-after`.
- [ ] **Step 4:** `go test -race ./internal/fakeprovider/` → PASS.
- [ ] **Step 5:** Commit `feat: add fake provider for tests and experiments`.

### Task 4: Upstream client

**Files:** Create `internal/upstream/client.go`; Test `internal/upstream/client_test.go`

**Interfaces:**
- Consumes: `sse.Reader`, `config.Deployment`.
- Produces: `upstream.NewClient(hc *http.Client, firstByte, idle time.Duration) *Client`; `(*Client).Stream(ctx context.Context, d config.Deployment, req ChatRequest) (*Stream, error)` — sends `model = d.UpstreamModel`, `stream: true`, `stream_options: {"include_usage": true}`; `(*Stream).Next() (Chunk, error)` returns `io.EOF` after `[DONE]`; `(*Stream).Close()`.
- Errors (all usable with `errors.As`/`Is`): `*StatusError{Code int; RetryAfter time.Duration}`; `ErrFirstByteTimeout`; `ErrIdleTimeout`; `ErrDropped` (body ended without `[DONE]`); `sse.ErrMalformed` wrapped; context errors passed through unchanged. Helper `upstream.Classify(err error) Kind` with `Kind` ∈ `KindRateLimited, KindServer, KindTimeout, KindDropped, KindMalformed, KindCanceled, KindClient` (4xx other than 429).
- Idle timeout implemented with a timer reset on every chunk that cancels a derived context.

- [ ] **Step 1: Tests** against `httptest.Server(fakeprovider.New(...))`: `TestStreamOK` (5 chunks, usage, EOF), `TestStatus429` (`StatusError.Code == 429`, `RetryAfter == 2s`, `Classify == KindRateLimited`), `TestFirstByteTimeout` (latency 200ms, firstByte 50ms → `ErrFirstByteTimeout`), `TestIdleTimeout` (handler that sends one chunk then sleeps), `TestDropped`, `TestMalformed`, `TestCancelPropagates` (cancel ctx after first chunk → `Next` returns `context.Canceled` within 100ms and provider `TokensAfterCancel ≤ 1`).
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `go test -race ./internal/upstream/` → PASS.
- [ ] **Step 5:** Commit `feat: add OpenAI-style upstream client with error classification`.

### Task 5: Stream pump and pass-through endpoint

**Files:** Create `internal/stream/pump.go`, `internal/proxy/proxy.go` (single-deployment version), `internal/api/server.go`, `internal/api/chat.go`, `internal/api/errors.go`, `cmd/gateway/main.go`; Test `internal/stream/pump_test.go`, `internal/api/chat_test.go`

**Interfaces:**
- Consumes: Tasks 1–4.
- Produces:
  - `stream.Source interface{ Next() (upstream.Chunk, error) }`; `stream.Sink interface{ Send(upstream.Chunk) error }` (a Sink writes and flushes one chunk, applying the write deadline).
  - `stream.Pump(ctx context.Context, src Source, sink Sink, opts Options) Result`; `Options{ChanSize int; HoldBack int}`; `Result{Flushed int; Text string; Usage *upstream.Usage; SrcErr, SinkErr error}`. Reader goroutine → `make(chan upstream.Chunk, ChanSize)` → caller goroutine. When `HoldBack > 0`, the first `HoldBack` chunks are buffered and flushed together (used by strategy D). Pump returns when src ends, src errors, sink errors, or ctx is done; it always stops the reader goroutine before returning.
  - `proxy.Proxy` with `New(deps Deps, opts Options) *Proxy` and `(*Proxy).Serve(ctx context.Context, req upstream.ChatRequest, sink stream.Sink) Outcome`. `Outcome{Deployments []string; Usage upstream.Usage; OutputText string; Flushed int; Err error; ErrKind upstream.Kind}`. This task: picks the first deployment for the model, no retries.
  - `api.NewServer(deps api.Deps) http.Handler` routing `POST /v1/chat/completions`, `GET /healthz`. `api.writeError(w, status int, typ, msg string)` JSON `{"error":{"type":..,"message":..}}`.
  - Sink implementation `api.sseSink` wraps `sse.Writer`; non-stream requests use `api.bufferSink` that collects text and returns a single OpenAI-style `chat.completion` JSON with `usage`.

- [ ] **Step 1: Tests:** `TestPumpInOrder` (fake source of 1000 chunks → sink receives same sequence), `TestPumpStopsReaderOnSinkError`, `TestPumpHoldBack` (HoldBack 3, source fails after 2 → `Flushed == 0`), `TestChatStreamsIntact` (gateway `httptest.Server` → fake provider; client reads all frames; concatenated text equals `tok0001 … tok0050 `, last frame `[DONE]`), `TestChatErrorFrameOnDrop` (DropAfterK 5 → 5 data frames, then `event: error` with type `upstream_dropped`, no `[DONE]`), `TestChatNonStream` (`stream:false` → 200 JSON, `choices[0].message.content` equals all tokens, `usage.completion_tokens == 16`) — Review Focus 1.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** Implement. Error-frame `type` values: `upstream_rate_limited`, `upstream_server_error`, `upstream_timeout`, `upstream_dropped`, `upstream_malformed`, `budget_exceeded`.
- [ ] **Step 4:** `go test -race ./internal/stream/ ./internal/api/` → PASS. Manually: `make fake` and `go run ./cmd/gateway`, `curl -N` shows streamed tokens.
- [ ] **Step 5:** Commit `feat: stream chat completions through a bounded pump`.

### Task 6: Circuit breaker

**Files:** Create `internal/breaker/breaker.go`; Test `internal/breaker/breaker_test.go`

**Interfaces:**
- Produces: `type State int` (`Closed, Open, HalfOpen`, `String()` → `"closed"|"open"|"half_open"`); `type Outcome int` (`Success, Failure, RateLimited, Ignore`); `breaker.New(cfg Config, now func() time.Time) *Breaker`; `Config{Window time.Duration (10s); MinRequests int (5); FailureRatio float64 (0.5); Cooldown time.Duration (10s); MaxCooldown time.Duration (2m); Probes int (3)}`; `(*Breaker).Allow() (report func(Outcome, retryAfter time.Duration), ok bool)`; `(*Breaker).State() State`; `(*Breaker).Snapshot() Snapshot{State string; OpenUntil time.Time; FailureRatio float64; Requests int}`.
- Rules from spec §1: 429 opens immediately with cooldown = `retryAfter` if > 0 else `Cooldown`; half-open admits ≤ `Probes` concurrent; all probes `Success` → Closed and cooldown resets; any probe failure → Open with doubled cooldown capped at `MaxCooldown`; `Ignore` releases a probe slot without counting.

- [ ] **Step 1: Tests** with fake clock: `TestOpensOnFailureRatio`, `TestOpensImmediatelyOn429`, `TestRetryAfterSetsCooldown`, `TestHalfOpenAfterCooldown`, `TestHalfOpenLimitsProbes` (4th concurrent `Allow` → `ok == false`), `TestProbesSucceedClose`, `TestProbeFailureDoublesCooldown` (10s → 20s → 40s, capped 2m), `TestIgnoreDoesNotCount`, `TestConcurrentAllow` (1000 goroutines, `-race`).
- [ ] **Step 2:** run → FAIL. **Step 3:** implement (mutex + ring of per-second buckets for the window). **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: add per-deployment circuit breaker`.

### Task 7: Weighted router and admin endpoint

**Files:** Create `internal/router/router.go`, `internal/api/admin.go`; Modify `internal/proxy/proxy.go`, `internal/api/server.go`; Test `internal/router/router_test.go`, `internal/api/admin_test.go`, `internal/proxy/proxy_test.go`

**Interfaces:**
- Consumes: `breaker.Breaker`, `config.Deployment`.
- Produces: `router.New(deps []config.Deployment, newBreaker func() *breaker.Breaker, rnd *rand.Rand, policy Policy) *Router`; `Policy` ∈ `Weighted, EWMA`; `(*Router).Pick(model string, exclude map[string]bool) (config.Deployment, func(breaker.Outcome, time.Duration), error)`; errors `router.ErrUnknownModel`, `router.ErrNoHealthy`; `(*Router).Candidates(model string) []config.Deployment`; `(*Router).ObserveTTFT(name string, d time.Duration)` (EWMA α = 0.2); `(*Router).Snapshot() []DeploymentStatus{Name, Model string; Weight int; Breaker breaker.Snapshot; EWMATTFTms float64}`.
- Proxy now uses `Router.Pick` and reports outcomes: `KindCanceled` → `Ignore`; `KindRateLimited` → `RateLimited`; server/timeout/dropped/malformed → `Failure`; stream completed → `Success`.
- `GET /admin/deployments` requires `Authorization: Bearer $ADMIN_TOKEN`; 401 otherwise; returns JSON array of `DeploymentStatus`.
- API maps `ErrUnknownModel` → 400 `model_not_found`; `ErrNoHealthy` → 503 `no_healthy_deployment`.

- [ ] **Step 1: Tests:** `TestWeightedDistribution` (weights 1:3, 40,000 picks, share of second within 0.75 ± 0.02), `TestSkipsOpenBreaker`, `TestExclude`, `TestUnknownModel`, `TestEWMAPicksFastest`, `TestTrafficLeavesFailingDeployment` (two fakes, A returns 429 always; 200 sequential gateway requests; after the first, A receives 0 requests during its cooldown; all 200 succeed via B — the first request is retried in Task 8, so here assert ≥ 199 succeed), `TestUnknownModel400` (Review Focus 2: 400 `model_not_found`, fake receives 0 requests), `TestAdminRequiresToken`, `TestAdminShowsOpenBreaker` (`state == "open"` for A).
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: route by weight across healthy deployments`.

### Task 8: Retry budget and pre-first-byte retries

**Files:** Create `internal/retry/budget.go`, `internal/retry/backoff.go`; Modify `internal/proxy/proxy.go`; Test `internal/retry/retry_test.go`, `internal/proxy/retry_test.go`

**Interfaces:**
- Produces: `retry.NewBudget(ratio float64, floorPerSec int, window time.Duration, now func() time.Time) *Budget`; `(*Budget).RecordAttempt()`; `(*Budget).TryRetry() bool` (allowed if `retries+1 ≤ ratio × attempts + floorPerSec × windowSeconds`, counted over the rolling window); `(*Budget).Stats() (attempts, retries int)`. `retry.Backoff(attempt int, base, cap time.Duration, rnd *rand.Rand) time.Duration` — full jitter `rnd.Int63n(min(cap, base<<attempt))`.
- Proxy: an attempt is retryable only if `Flushed == 0` and the kind is not `KindClient`/`KindCanceled`; each retry calls `TryRetry`, sleeps `Backoff` with `select` on `ctx.Done()`, excludes tried deployments. Max attempts = number of candidates.

- [ ] **Step 1: Tests:** `TestBudgetRatio` (100 attempts → exactly `20 + floor×10` retries allowed, the next denied), `TestBudgetWindowSlides`, `TestBackoffBounds` (10,000 samples within `[0, min(cap, base<<n))`), `TestRetriesBeforeFirstByteOnly` (A drops after 3 chunks → no retry, error frame; A 503 before first byte → retried on B, client sees full stream), `TestRetriesWithinBudget` (G5: flapping provider 50% 5xx, 2,000 requests at 50 concurrency; assert `retries ≤ 0.2 × attempts + floor × window_s` at every 1s sample).
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: retry before first byte under a retry budget`.

### Task 9: Cancellation and slow-client policy

**Files:** Modify `internal/api/chat.go`, `internal/stream/pump.go`; Test `internal/api/cancel_test.go`

**Interfaces:**
- Consumes: `stream.Pump`, `upstream.Client`.
- Produces: `api.sseSink.Send` sets `SetWriteDeadline(now + WriteTimeout)` before each write and returns `stream.ErrSlowClient` on deadline; proxy maps it to `KindCanceled` (breaker `Ignore`). Outcome gains `ClientGone bool`.

- [ ] **Step 1: Tests:** `TestDisconnectCancelsUpstream` (G2: client reads 3 chunks then closes; fake `TokensAfterCancel ≤ 1` and fake sees request ctx done within 200ms — measured via a `Done` timestamp the fake records), `TestSlowClientDisconnected` (raw TCP client with 4KB receive buffer that never reads; `WriteTimeout` 500ms; gateway closes connection within 2s, upstream canceled), `TestMemoryPerStreamBounded` (G4: 200 non-reading clients, fake at 10,000 tok/s; after 3s `runtime.ReadMemStats().HeapInuse` growth / 200 < 256KB), `TestDisconnectDuringBackoff` (Review Focus 4: A 503, backoff forced to 1s via test hook; client disconnects at 100ms; B receives 0 requests; Outcome `ClientGone`).
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: cancel upstream on disconnect and drop slow clients`.

### Task 10: Postgres ledger and tenant auth

**Files:** Create `internal/ledger/store.go`, `internal/ledger/migrations/001_init.sql`, `internal/auth/auth.go`, `internal/testenv/testenv.go`; Modify `internal/api/chat.go`, `cmd/gateway/main.go`; Test `internal/ledger/store_test.go` (`//go:build integration`), `internal/auth/auth_test.go`

**Interfaces:**
- Produces:
  - Schema exactly as spec "Data model" (plus `expires_at` and the partial index).
  - `ledger.Open(ctx, url string) (*Store, error)`; `(*Store).Migrate(ctx) error` (embedded SQL via `embed`, applied in a `schema_migrations(version int)` table, idempotent).
  - `type Row struct{ RequestID uuid.UUID; TenantID, IdempotencyKey, Provider, Status string; Reserved int64; Settled *int64; CreatedAt, ExpiresAt time.Time }`.
  - `InsertReserved(ctx, r Row) error` → `ledger.ErrDuplicate{Existing Row}` on unique violation of `(tenant_id, idempotency_key)`.
  - `Settle(ctx, id uuid.UUID, settled int64, provider string) (Row, error)` and `Release(ctx, id uuid.UUID) (Row, error)` — both only transition from `reserved`; else `ledger.ErrNotReserved`.
  - `ExpireStale(ctx, now time.Time) ([]Row, error)` — `UPDATE … SET status='expired', settled_micro_usd = reserved_micro_usd … WHERE status='reserved' AND expires_at < now RETURNING …`.
  - `Remaining(ctx) (map[string]int64, error)` — per tenant `budget − sum(settled where settled/expired) − sum(reserved where reserved)`.
  - `TenantByKeyHash(ctx, hash []byte) (Tenant, error)`; `type Tenant struct{ ID string; BudgetMicroUSD int64; RPMLimit int }`; `CreateTenant(ctx, t Tenant, apiKey string) error`.
  - `auth.Authenticator` with `Tenant(ctx, authorizationHeader string) (ledger.Tenant, error)`; `auth.ErrUnauthorized`; 30s in-memory cache keyed by hash.
  - `testenv.Postgres(t) *ledger.Store` (fresh schema per test via `CREATE SCHEMA test_<rand>` + `search_path`), `testenv.Redis(t) *redis.Client` (DB flushed), `testenv.Toxiproxy(t)`.
  - API: missing/invalid key → 401 `invalid_api_key`.

- [ ] **Step 1: Tests:** `TestMigrateIdempotent`, `TestInsertDuplicateKey`, `TestSettleOnlyFromReserved`, `TestExpireStale`, `TestRemaining`, `TestAuthHashLookup`, `TestChatRequiresKey` (401).
- [ ] **Step 2:** `make up && make itest` → FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: add Postgres ledger and API key auth`.

### Task 11: Redis token-bucket limiter

**Files:** Create `internal/limiter/limiter.go`, `internal/limiter/bucket.lua`, `internal/limiter/local.go`; Modify `internal/api/chat.go`; Test `internal/limiter/local_test.go`, `internal/limiter/limiter_test.go` (`integration`)

**Interfaces:**
- Produces: `limiter.New(rdb *redis.Client, mode Mode, instances int) *Limiter`; `Mode` ∈ `FailOpen, FailClosed, LocalFraction`; `(*Limiter).Allow(ctx, tenant string, rpm, burst int) (Decision, error)`; `Decision{Allowed bool; Degraded bool}`; `limiter.ErrUnavailable` (only in `FailClosed`).
- `bucket.lua`: KEYS[1] `bucket:{tenant}`; ARGV rate-per-ms, burst; time from `redis.call('TIME')`; refill, take 1 if ≥ 1, `PEXPIRE` 2× full-refill time; returns `{allowed, tokens_x1000}`. Loaded via `redis.NewScript` (EVALSHA with EVAL fallback).
- `local.go`: in-memory bucket with capacity `ceil(burst/instances)`, rate `rpm/60/instances`, same refill math; used in `LocalFraction` mode when Redis errors.
- API: denied → 429 `rate_limited` with `Retry-After`; `ErrUnavailable` → 503.

- [ ] **Step 1: Tests:** `TestLocalBucketBurstRefill` (unit, fake clock), `TestBurst` (burst 10 → 10 allowed, 11th denied), `TestRefill` (rpm 600 → +1 token per 100ms), `TestConcurrentAdmissions` (1,000 goroutines, burst 50, rpm 60 → exactly 50 allowed), `TestAgainstOracle` (G6: replay a recorded arrival schedule; admitted count equals the exact-oracle count within ±1), `TestRedisDownModes` (Toxiproxy disables the redis proxy; `FailOpen` admits all, `FailClosed` returns `ErrUnavailable`, `LocalFraction` with instances 2 admits ≤ `ceil(burst/2) + elapsed × rate/2`).
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: add Redis token-bucket rate limiter with outage modes`.

### Task 12: Budget reserve, settle, release, idempotency

**Files:** Create `internal/budget/cost.go`, `internal/budget/manager.go`, `internal/budget/reserve.lua`, `internal/budget/refund.lua`; Modify `internal/api/chat.go`, `internal/proxy/proxy.go`; Test `internal/budget/cost_test.go`, `internal/budget/manager_test.go` (`integration`), `internal/api/budget_test.go` (`integration`)

**Interfaces:**
- Consumes: `ledger.Store`, Redis, `router.Candidates`.
- Produces:
  - `budget.EstimateInputTokens(msgs []upstream.Message) int` = Σ `len(content)` bytes + 8 per message.
  - `budget.ClampMaxTokens(requested *int, maxContext, inputTokens int) (int, error)` → `ErrPromptTooLong` if `inputTokens ≥ maxContext`; `ErrBadMaxTokens` if requested ≤ 0; else `min(requested or ∞, maxContext − inputTokens)`.
  - `budget.MaxCost(d config.Deployment, inputTokens, maxTokens int) int64` = `ceilDiv(in×PriceIn, 1000) + ceilDiv(max×PriceOut, 1000)`; `budget.Actual(d config.Deployment, u upstream.Usage) int64` same formula.
  - `budget.NewManager(store *ledger.Store, rdb *redis.Client, ttl time.Duration, reservationOn bool) *Manager`.
  - `(*Manager).Reserve(ctx, ReserveReq{RequestID uuid.UUID; TenantID, IdempotencyKey string; Amount int64}) (*Reservation, error)` — errors `ErrInsufficient`, `*ledger.ErrDuplicate`, `ErrUnavailable`. Order per spec §4: ledger row first, then `reserve.lua` (`budget:{tenant}`: if ≥ amount `DECRBY` → 1 else 0; if key missing return −1 → caller rebuilds via `EnsureLoaded` then retries once).
  - `(*Manager).Extend(ctx, r *Reservation, extra int64) error` — adds to the row's `reserved_micro_usd` and Redis (strategy C).
  - `(*Manager).Settle(ctx, r *Reservation, actual int64, provider string) (settled int64, err error)` — `settled = min(actual, reserved)`; increments metric `budget_settle_over_reserve_total` when `actual > reserved`; ledger `Settle`, then `refund.lua` `INCRBY reserved − settled`.
  - `(*Manager).Release(ctx, r *Reservation) error`.
  - `(*Manager).EnsureLoaded(ctx) error` — if `budget:gen` missing: `SET budget:{t}` from `store.Remaining` for every tenant, then `SET budget:gen`; guarded by `SET NX` lock key.
  - Reservation off: `Reserve` writes the ledger row with `Amount` but skips the Lua check (check-then-spend: it reads `budget:{tenant}` and rejects only if already ≤ 0); `Settle` does `DECRBY settled` instead of refund.
- API flow: auth → limiter → parse → `router.Candidates` (unknown model 400) → clamp/estimate (400 `prompt_too_long` / `invalid_max_tokens`) → `amount = max over candidates of MaxCost` → `Reserve` (402 `budget_exceeded`, 409 `duplicate_request` with `{"request_id":…, "status":…}`, 503) → proxy → `Outcome.Usage.CompletionTokens == 0 && OutputText == ""` ? `Release` : `Settle(Actual(lastDeployment, usage))`. Settle uses `context.WithoutCancel` so a client disconnect still settles.

- [ ] **Step 1: Tests:** `TestCostCeil` (in 1, price 1 → 1 µ$; in 1000, price 150 → 150), `TestClamp` table, `TestEstimateUpperBound` (byte count ≥ fake's prompt_tokens for ASCII and for `"日本語"`), `TestReserveInsufficient`, `TestSettleRefundsDifference`, `TestReleaseReturnsAll`, `TestSpendNeverExceedsBudget` (G1: budget 10,000 µ$, each request max-cost 300 µ$, 200 concurrent requests through the gateway; `Σ settled ≤ 10,000`, and Redis `budget:{t}` equals `store.Remaining`), `TestOvershootWithoutReservation` (same with reservation off: test records overshoot and asserts `Σ settled > 10,000` to prove the experiment measures something), `TestIdempotencyChargesOnce` (G3: 20 concurrent requests with the same key → exactly 1 upstream request, 1 ledger row, 19 × 409), `TestPromptTooLong` and `TestZeroMaxTokens` (Review Focus 3: 400, zero ledger rows), `TestEmptyStreamReleased` (Review Focus 5: fake with `Empty: true` returns `[DONE]` only → row `released`, Redis unchanged).
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: reserve budget before calls and settle after`.

### Task 13: Reconciler

**Files:** Create `internal/reconciler/reconciler.go`; Modify `cmd/gateway/main.go`; Test `internal/reconciler/reconciler_test.go` (`integration`)

**Interfaces:**
- Consumes: `ledger.Store.ExpireStale`, `budget.Manager.EnsureLoaded`.
- Produces: `reconciler.New(store *ledger.Store, mgr *budget.Manager, every time.Duration, now func() time.Time) *Reconciler`; `(*Reconciler).RunOnce(ctx) (expired int, err error)` — takes `pg_try_advisory_lock(72_656_c)`; skips if not acquired; calls `ExpireStale` then `EnsureLoaded`; `(*Reconciler).Run(ctx)` loops on a ticker.
- Expired rows are settled at full reserved amount; Redis is not refunded (the reserved amount was already decremented).

- [ ] **Step 1: Tests:** `TestCrashBetweenReserveAndSettle` (Reserve, then drop the Manager without settling; advance clock past TTL; `RunOnce` → 1 expired, row `settled_micro_usd == reserved`, `store.Remaining` matches Redis), `TestRebuildAfterRedisFlush` (`FLUSHALL`, `RunOnce` → `budget:{t}` restored equal to `Remaining`), `TestOnlyOneInstanceRuns` (two reconcilers concurrently → total expired equals rows, no double processing), `TestRedisKilledAndRestarted` (Toxiproxy cut during a run → Reserve returns 503, after restore requests succeed and Redis matches Postgres).
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: expire stale reservations and rebuild Redis counters`.

### Task 14: Mid-stream failover strategies A–D

**Files:** Create `internal/proxy/splice.go`; Modify `internal/proxy/proxy.go`; Test `internal/proxy/splice_test.go`, `internal/proxy/strategy_test.go`

**Interfaces:**
- Consumes: `stream.Pump` (`HoldBack`), `router.Pick`, `budget.Manager.Extend` via `proxy.Deps.Extend func(ctx context.Context, extra int64) error` (nil when budget is off).
- Produces: `proxy.Strategy` ∈ `StrategyA, StrategyB, StrategyC, StrategyD`; `proxy.Options{Strategy Strategy; HoldBackN int; SpliceBound int; ...}`; `proxy.Splice(sent, continuation string, bound int) (suffixToEmit string)` — removes the longest suffix of `sent` (≤ `bound` chars) that is a prefix of `continuation`; Outcome gains `Strategy`, `FailoverUsed bool`, `Attempts int`.
- Behaviour per spec §8. A: retries only when no upstream byte has arrived; any later failure is an error frame. B: also restarts on a fallback when upstream bytes arrived but `Flushed == 0`. C: request = original messages + `{role:"assistant", content: sentText}`; `Extend(MaxCost(fallback, newInput, remainingMaxTokens))` first; refused → A. Continuation chunks pass through `Splice` until overlap is resolved, then forward unchanged. D: `Pump` with `HoldBack = HoldBackN`; failure while `Flushed == 0` → restart on fallback; after → A. Usage for settlement sums both attempts; Outcome lists every deployment used.

- [ ] **Step 1: Tests:** `TestSpliceOverlap` table: `Splice("tok0001 tok0002 ", "tok0002 tok0003 ", 200) == "tok0003 "`; no overlap `Splice("ab", "cd", 200) == "cd"`; full overlap `Splice("tok0001 ", "tok0001 ", 200) == ""`; overlap longer than bound `Splice(s, s+"x", 3) == s+"x"` for a 10-char `s`, `TestStrategyAErrorFrame`, `TestStrategyBRestartsWhenNothingFlushed` (writer stalled via slow sink so upstream bytes arrive before flush), `TestStrategyCSplices` (A drops after 5, B continues numbering → client text exactly `tok0001 … tok0016 ` with no gaps/dupes), `TestStrategyCBudgetRefusedFallsBackToA`, `TestStrategyDHidesEarlyFailure` (drop after 3, N 8 → client sees full stream from B, never an error), `TestStrategyDLateFailureErrors` (drop after 12, N 8 → error frame).
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: add mid-stream failover strategies`.

### Task 15: Metrics and health

**Files:** Create `internal/metrics/metrics.go`; Modify `internal/api/server.go`, proxy, breaker wiring, limiter, budget, stream; Test `internal/metrics/metrics_test.go`, `internal/api/health_test.go`

**Interfaces:**
- Produces: `metrics.New(reg prometheus.Registerer) *Metrics` with fields (names fixed): `gateway_requests_total{outcome}`, `gateway_ttft_seconds` (histogram), `gateway_stream_duration_seconds`, `gateway_active_streams` (gauge), `gateway_breaker_state{deployment}` (0 closed / 1 half_open / 2 open), `gateway_retries_total`, `gateway_retry_budget_denied_total`, `gateway_limiter_decisions_total{mode,result}`, `gateway_budget_micro_usd_total{kind=reserved|settled|released|expired}`, `gateway_slow_client_disconnects_total`, `budget_settle_over_reserve_total`. `GET /metrics` via `promhttp`. `GET /healthz` → 200 `{"redis":"ok","postgres":"ok"}` or 503 naming the failing dependency.

- [ ] **Step 1: Tests:** `TestMetricsExposed` (scrape `/metrics`, every name above present after one request), `TestHealthzReportsRedisDown` (integration, Toxiproxy).
- [ ] **Step 2:** FAIL. **Step 3:** implement. **Step 4:** PASS.
- [ ] **Step 5:** Commit `feat: expose Prometheus metrics and health checks`.

### Task 16: Experiments and README

**Files:** Create `experiments/k6/latency.js`, `experiments/k6/concurrency.js`, `experiments/cmd/{overshoot,limiter,fallback,strategies,littles}/main.go`, `experiments/results/*.md`, `experiments/README.md`, `README.md`

**Interfaces:**
- Consumes: the running stack (`make up`, `go run ./cmd/fakeprovider`, `go run ./cmd/gateway`).
- Each `experiments/cmd/<name>` prints a Markdown table to stdout; `make experiments` writes them to `experiments/results/<name>.md`.
  - `latency.js`: 50 VUs, 60s, against gateway and against the fake directly; reports p50/p95/p99 of TTFT and total; `results/latency.md` table "direct vs gateway, added".
  - `concurrency.js`: ramp to 5,000 streams with slow token rate; record peak concurrent streams and `go_memstats_heap_inuse_bytes / gateway_active_streams`.
  - `overshoot`: concurrency 1, 10, 50, 200, 500 × reservation on/off → overshoot µ$ and %.
  - `limiter`: each Redis-down mode vs oracle → admitted, oracle, error %.
  - `fallback`: injected fault rate 0–50% in 10% steps → success rate with/without fallback deployment.
  - `strategies`: drop-after-k ∈ {2, 6, 12} × A–D → success %, garbled %, duplicated %, extra TTFT ms, extra cost µ$. Garbled/duplicated computed by checking the numbered token sequence.
  - `littles`: steady load; compare mean `gateway_active_streams` with throughput × mean latency; report ratio.
- README: what it is, guarantees table with links to the tests, quick start (`make up`, run fake + gateway, `curl`), config reference, strategy table copied from results, OTel note.

- [ ] **Step 1:** Write `strategies` first and run it; table has 12 rows, every success % present.
- [ ] **Step 2:** Write and run the rest; each results file non-empty, numbers plausible (gateway added p50 < 5ms vs fake).
- [ ] **Step 3:** Write README with real numbers from results.
- [ ] **Step 4:** `make test && make itest` → PASS on a clean checkout.
- [ ] **Step 5:** Commit `docs: add experiment results and README` (scripts in a separate prior commit `feat: add load and failure experiments`).

### Task 17 (optional): OpenTelemetry spans

**Files:** Create `internal/telemetry/otel.go`; Modify `cmd/gateway/main.go`, `internal/proxy/proxy.go`

**Interfaces:**
- Produces: `telemetry.Setup(ctx, endpoint string) (shutdown func(context.Context) error, error)` — no-op when `OTEL_EXPORTER_OTLP_ENDPOINT` unset. Spans `chat` (server) → `attempt` (client, one per upstream try) with `gen_ai.system`, `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, using `go.opentelemetry.io/otel/semconv` pinned to one version; version named in README.

- [ ] **Step 1:** Test `TestSpansRecorded` with `tracetest.SpanRecorder`: one `chat` span, two `attempt` spans after a retry.
- [ ] **Step 2–4:** FAIL → implement → PASS.
- [ ] **Step 5:** Commit `feat: add optional OpenTelemetry spans`.
