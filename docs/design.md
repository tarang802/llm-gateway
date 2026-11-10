# llm-gateway design

A Go gateway that exposes one OpenAI-style streaming endpoint in front of several
model deployments. It routes each request to a healthy deployment, enforces per-tenant
rate limits and spending budgets, and has defined behaviour when a deployment fails —
including after it has already streamed text to the client.

## Problem

Teams that use several LLM providers need to:

- move traffic away from a deployment that is failing or slow;
- stop a tenant overspending when many requests arrive at once (each request sees
  "budget remaining", then all of them spend);
- stop paying for a response nobody is reading;
- handle a provider that dies after streaming part of an answer, where a silent retry
  would duplicate or garble output.

## Guarantees

Each guarantee has one dedicated test.

| # | Guarantee |
|---|-----------|
| G1 | With reservation on, total settled spend never exceeds a tenant's budget, at any concurrency. |
| G2 | A client disconnect cancels the upstream call within a bounded time. |
| G3 | One idempotency key is charged at most once. |
| G4 | Memory per stream stays bounded when the client reads slowly or not at all. |
| G5 | Retries stay within the retry budget. |
| G6 | Limiter admissions stay within the limit plus the slack documented for the chosen Redis-down mode. |

## Non-goals

Translating between provider dialects (one OpenAI-style dialect only), maintaining a
pricing table, an admin UI, authentication integrations, response caching. No gateway
library (LiteLLM or similar): the limiter, breaker, router, ledger and stream proxy are
written by hand.

## Stack

Go 1.22+ (`net/http`, `context`), Redis 7 with Lua scripts (`go-redis`), PostgreSQL 16
(`pgx`), Prometheus client, k6, Toxiproxy, Docker Compose.

Go is chosen for per-connection concurrency and cancellation. If Go blocks progress
badly, record an ADR in `docs/adr/` and move to TypeScript.

## Architecture

```
client --SSE--> gateway
                  |--> auth: api key -> tenant (sha256 hash lookup)
                  |--> limiter: token bucket per tenant (one Redis Lua script)
                  |--> budget.reserve(max_cost): ledger row in Postgres, then Redis Lua
                  |--> router: weighted random among healthy deployments for the model
                  |      '--> breaker (per deployment) --> upstream SSE stream
                  |<-- chunks flow back through a bounded channel to the client writer
                  |--> on upstream failure: retry (before first byte) or strategy A/B/C/D
                  '--> on end or cancel: budget.settle(actual) -> ledger row updated

reconciler (background): expires stale reservations, settles them conservatively
```

### Repository layout

```
cmd/gateway/          gateway binary
cmd/fakeprovider/     fake OpenAI-style provider used by all tests
internal/config/      YAML deployments + env settings
internal/api/         HTTP handlers, SSE writer, error frames
internal/auth/        api key -> tenant
internal/limiter/     token bucket (Lua) + Redis-down modes
internal/budget/      reserve / settle / release, cost estimation
internal/ledger/      Postgres access, migrations
internal/reconciler/  stale-reservation expiry, Redis rebuild
internal/router/      weighted selection, EWMA latency
internal/breaker/     per-deployment circuit breaker
internal/retry/       retry budget, jittered backoff
internal/stream/      upstream reader, bounded channel, client writer, slow-client policy
internal/failover/    mid-stream strategies A-D
internal/upstream/    OpenAI-style adapter (the only dialect)
internal/metrics/     Prometheus collectors
deploy/               docker-compose.yml, toxiproxy config
experiments/          k6 scripts, experiment runners, results
docs/adr/             architecture decision records
```

## Data model

**Deployments** come from `deployments.yaml`:

```yaml
deployments:
  - name: fast-a
    adapter: openai
    base_url: http://fakeprovider-a:9000
    model: gpt-small          # the model name clients request
    upstream_model: gpt-small # the name sent upstream
    weight: 3
    price_in: 150             # micro-USD per 1,000 input tokens
    price_out: 600            # micro-USD per 1,000 output tokens
    max_context: 16000
```

**PostgreSQL** is the source of truth.

```sql
tenants(
  id               text primary key,
  api_key_hash     bytea not null unique,   -- sha256 of the key
  budget_micro_usd bigint not null check (budget_micro_usd >= 0),
  rpm_limit        int not null check (rpm_limit > 0)
)

ledger(
  request_id         uuid primary key,
  tenant_id          text not null references tenants(id),
  idempotency_key    text,
  reserved_micro_usd bigint not null check (reserved_micro_usd >= 0),
  settled_micro_usd  bigint check (settled_micro_usd >= 0),
  status             text not null check (status in ('reserved','settled','released','expired')),
  provider           text,
  created_at         timestamptz not null default now(),
  expires_at         timestamptz not null,
  settled_at         timestamptz,
  unique (tenant_id, idempotency_key)
)
create index on ledger (status, expires_at) where status = 'reserved';
```

**Redis** holds hot counters that can always be rebuilt from Postgres:

- `bucket:{tenant}` — hash of `tokens`, `ts` for the token bucket.
- `budget:{tenant}` — remaining micro-USD: `budget - sum(settled) - sum(open reserved)`.
- `budget:gen` — a generation marker. If it is missing (Redis restarted empty), budget
  keys are rebuilt from the ledger before any reservation is accepted.

All money is integer micro-USD (`int64`). No floating point touches money.

## Interfaces

- `POST /v1/chat/completions` — body `model`, `messages`, `stream`, `max_tokens`;
  headers `Authorization: Bearer <key>` and optional `Idempotency-Key`.
  - Streaming response: `text/event-stream`, OpenAI-style `data: {chunk}` frames, final
    `data: [DONE]`.
  - Failure after the stream has started: `event: error` frame with
    `{"error":{"type":..., "message":...}}`, then the connection closes. No `[DONE]`.
  - Failure before the stream starts: normal JSON error with status 400 / 401 / 402
    (budget) / 409 (idempotency) / 429 (rate limit) / 503 (no healthy deployment).
  - `stream: false` is supported by buffering the same pipeline into one JSON response.
- `GET /healthz` — process liveness, plus Redis and Postgres reachability.
- `GET /metrics` — Prometheus.
- `GET /admin/deployments` — each deployment's breaker state, weight, EWMA latency,
  recent error rate. Protected by a static `ADMIN_TOKEN` from the environment.

## Core rules

### 1. Circuit breaker (per deployment)

`closed` → `open` when failures in a rolling window pass a threshold, or immediately on
a 429. Failures are 429, 5xx, connect errors and timeouts (time to first byte, and
idle time between chunks). After a cooldown (default 10s; for 429, `Retry-After` if
present) → `half-open`, which admits at most `probes` (default 3) concurrent requests.
All probes succeed → `closed`; any probe fails → `open` with doubled cooldown, capped.
A client disconnect is not a deployment failure.

### 2. Router

Weighted random among deployments that serve the requested model and whose breaker
admits traffic. Later option (`routing: ewma`): pick the lowest recent latency, using
an EWMA of time to first token. A request that is retried or fails over never goes back
to a deployment it already tried.

### 3. Limiter

Token bucket per tenant in one Lua script: capacity `burst` (default `rpm_limit`), refill
`rpm_limit / 60` tokens per second, time from Redis `TIME` so all gateway instances share
one clock. One admission costs one token.

Redis-down behaviour is an explicit mode:

| Mode | Behaviour | Documented slack |
|------|-----------|------------------|
| `fail_open` | admit everything | unbounded while Redis is down |
| `fail_closed` | reject with 503 | zero over-admission; availability loss |
| `local_fraction` | each instance runs an in-memory bucket of `limit ÷ instance_count` | ≤ one local burst per instance when traffic is uneven across instances |

Instance count comes from configuration (`GATEWAY_INSTANCES`); there is no discovery.

### 4. Budget

Cost of a request on deployment `d`:

```
max_cost(d) = ceil(est_input_tokens × price_in(d) / 1000)
            + ceil(max_tokens       × price_out(d) / 1000)
```

- `est_input_tokens` is the UTF-8 byte length of all message content plus a fixed
  per-message overhead. Byte length is an upper bound on BPE token count, so the estimate
  is conservative.
- `max_tokens` is required to be bounded: if the client omits it, or asks for more than
  the deployment allows, the gateway sets it to `max_context − est_input_tokens` and sends
  that value upstream, so the provider can never produce more than was reserved.
- The reservation uses the most expensive deployment that could serve the request
  (`max` over candidates), because failover may land on any of them.

**Reserve** (before the upstream call):

1. Insert the ledger row (`status = reserved`, `expires_at = now + reservation_ttl`). The
   unique `(tenant_id, idempotency_key)` makes this the idempotency check.
2. Run the reserve Lua script: if `budget:{tenant} ≥ amount`, decrement and admit;
   otherwise reject.
3. On reject, mark the row `released` and return 402.

The Postgres row is written first so a crash between the two steps errs toward
over-reserving (the rebuild counts the row) rather than losing track of money.

**Settle** (after the stream ends or is cancelled): `actual = input_tokens × price_in +
output_tokens × price_out` on the deployment(s) used. Token counts come from the
provider's final `usage` chunk; if the stream ended without one, input uses the
estimate and output uses the byte length of the text received. Settled amount is
`min(actual, reserved)`. If provider-reported usage gives `actual > reserved`,
`gateway_budget_settle_over_reserve_total` counts it (it should never happen, because
`max_tokens` is enforced); an estimate, which is only an upper bound, never counts.
One transaction marks the row `settled`; then a Lua
script returns `reserved − settled` to `budget:{tenant}`.

**Release**: no output tokens were produced (failure before first byte, every
attempt failed) → `status = released`, the full amount is returned.

**Switch**: `budget.reservation: false` skips the reserve step and only charges at
settle (check-then-spend), so the same concurrency test measures the overshoot.

If Redis is down, reservations fail closed (503). Money safety wins over availability;
the limiter modes do not apply to the budget.

### 5. Idempotency

A request with an `Idempotency-Key` that matches an existing ledger row for the tenant
gets 409 with the original `request_id` and status. It is never charged again. The
response body is not cached (out of scope); the client re-issues with a new key if it
needs a new answer.

### 6. Retries

Retries happen only before the first byte is flushed to the client. They are capped by
a retry budget: retries in a rolling 10s window may not exceed 20% of first attempts in
that window, plus a floor of 3 per second so a quiet gateway can still retry. Backoff is
full jitter: `sleep = random(0, min(cap, base × 2^attempt))`, base 50ms, cap 1s. Each
retry goes to a different deployment (router rule) and respects breakers.

### 7. Streaming, cancellation and backpressure

- One goroutine reads upstream; the handler goroutine writes to the client.
- The request context comes from the client connection and is passed to the upstream
  request. A client disconnect cancels the context, which aborts the upstream read and
  closes the upstream connection, so the provider stops generating.
- Reader and writer are joined by a bounded channel (default 64 chunks). When it is
  full the reader blocks, so it stops reading from the upstream socket and TCP
  backpressure reaches the provider. Memory per stream is bounded by channel size ×
  max chunk size plus fixed buffers.
- Slow-client policy: each client write has a deadline (`http.ResponseController`,
  default 10s). A client that does not drain within it is disconnected, which cancels
  the upstream call (G2) and settles for what was produced.

### 8. Mid-stream failover strategies

Configured globally with a per-model override. "Flushed" means bytes written and
flushed to the client.

- **A — error frame.** On upstream failure after the first flush, send `event: error` and
  close. Before the first flush, normal retry rules apply.
- **B — restart if nothing flushed.** Identical to A once anything is flushed; if the
  failure happens before any flush, restart on a fallback deployment. (Differs from A
  only in counting streams that failed between upstream first byte and first flush, which
  is non-empty because the writer can lag the reader.)
- **C — continuation splice.** On failure after a flush, call a fallback deployment with
  the original messages plus the partial output as an assistant prefix, then splice its
  stream onto the client stream. Overlap is removed by finding the longest suffix of the
  sent text that is a prefix of the continuation (bounded to 200 characters). Before
  calling the fallback, an extra reservation for the continuation's max cost is made; if
  it is refused, behave as A.
- **D — hold back N tokens.** Buffer the first N chunks (default 8) before flushing
  anything. A failure inside that window restarts silently on a fallback; after it,
  behave as A. Costs extra time to first token.

The comparison experiment measures, for each strategy: success rate, garbled output,
duplicated output, extra time to first token, and extra cost.

### 9. Reconciler

Runs every 30s (one instance wins a Postgres advisory lock). Rows with
`status = reserved` and `expires_at < now()` become `expired`, settled at the full
reserved amount (the conservative maximum, since actual usage is unknown). Reservation
TTL (`RESERVATION_TTL`, default 15m) should exceed the longest request plus a margin.
A request that outlives it is not lost: its late settle (or release) moves the
`expired` row to `settled` (or `released`) and refunds the unused part to Redis exactly
as for a `reserved` row, which keeps Redis and the ledger equal because `expired` and
`reserved` both count the full reservation. Late settles are counted
(`gateway_budget_late_settle_total`). The reconciler also rebuilds Redis budget keys
from the ledger when `budget:gen` is missing.

## Fake provider

`cmd/fakeprovider` speaks the same OpenAI-style SSE dialect. Flags:

`--latency` (time to first token), `--tokens-per-sec`, `--429-rate`, `--5xx-rate`,
`--drop-after-k` (cut the connection after k chunks), `--garble` (send malformed SSE
frames), `--seed`.

It emits one token per chunk with a deterministic, numbered text (`tok0001 tok0002 …`)
so tests can detect duplication, gaps and garbling exactly. It reports `usage` in the
final chunk and counts tokens it generated after a client went away, so G2 can be
measured from the provider side. All tests use it; a real-provider adapter runs only in
one integration test behind `-tags realprovider` and an API key.

## Testing

- Unit tests: breaker state machine, router selection, cost arithmetic, retry budget,
  splice overlap, SSE parsing (including malformed frames).
- Integration tests (`-tags integration`): real Redis and Postgres from
  `deploy/docker-compose.yml`, gateway and fake provider run in-process. One test per
  guarantee G1–G6, plus the failure tests: 429 and 5xx storms, latency spikes, drop after
  k tokens, malformed SSE, client disconnect, Redis killed and restarted (Toxiproxy),
  gateway killed between reserve and settle, duplicate idempotency key, a client that
  never reads.
- The limiter accuracy test compares admissions against an exact in-process oracle fed
  the same timestamps.

Go is not installed on this machine yet; tests can run through the `golang` Docker image
until it is.

## Experiments

Scripts in `experiments/`, results committed as Markdown tables:

1. Added latency vs calling the fake provider directly — p50/p95/p99 under k6.
2. Maximum concurrent streams and memory per stream.
3. Limiter accuracy against the exact oracle, per Redis-down mode.
4. Budget overshoot vs concurrency, reservation on and off.
5. Fallback success vs injected fault rate.
6. Strategy A–D comparison table.
7. Little's Law check: measured concurrency vs throughput × latency.

## Observability

Prometheus metrics: requests by outcome, time to first token, stream duration, breaker
state per deployment, retries and retry-budget rejections, limiter admissions and
rejections by mode, reserved / settled / released / expired micro-USD, active streams,
slow-client disconnects. Optional OpenTelemetry spans with the GenAI semantic
conventions pinned to one version in `go.mod` and noted in the README.

## Milestones

1. Fake provider and pass-through streaming endpoint. Test: chunks arrive intact and in order.
2. Weighted routing and cooldown on 429. Test: traffic leaves a failing deployment.
3. Redis Lua token bucket. Tests: burst, refill, concurrency.
4. Budget reserve / settle / release and the reconciler. Test: concurrency, reservation on and off; crash between reserve and settle.
5. Breaker half-open, retry budget, cancellation, slow-client policy.
6. Failover strategies A–D and the comparison experiment.
7. k6 scripts, Prometheus metrics, optional OpenTelemetry spans.

Release: milestones 1–7 pass their tests; the strategy table and k6 scripts are in the
repository.

## Risks

- **Go slows early progress.** Record an ADR and move to TypeScript if it blocks.
- **Strategy C splices badly.** Measure garbled and duplicated output and report it honestly.
- **GenAI telemetry conventions are still changing.** Pin the version.
- **Byte-length estimate over-reserves heavily for non-English text.** Accepted: it is
  conservative, and the difference is refunded at settle.
