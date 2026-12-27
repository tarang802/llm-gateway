# llm-gateway

A Go gateway that exposes one OpenAI-style streaming endpoint
(`POST /v1/chat/completions`) in front of several model deployments. It routes
each request to a healthy deployment, enforces per-tenant rate limits and
spending budgets, cancels the upstream call when the client goes away, and has
defined, measured behaviour when a deployment fails after it has already
streamed part of an answer. It exists because the usual approach (check the
budget, then spend; retry on any error) overspends under concurrency and
duplicates or garbles text when a provider dies mid-stream. Limiter, breaker,
router, ledger and stream proxy are written by hand on `net/http`, Redis Lua
scripts and Postgres; there is no gateway library underneath.

## Architecture

```
client --SSE--> gateway
                  |--> auth: API key -> tenant (sha256 lookup in Postgres, cached 30s)
                  |--> limiter: token bucket per tenant (one Redis Lua script)
                  |--> budget.reserve(max cost): ledger row in Postgres, then Redis Lua
                  |--> router: weighted random among healthy deployments for the model
                  |      '--> breaker (per deployment) --> upstream SSE stream
                  |<-- chunks flow back through a bounded channel to the client writer
                  |--> on upstream failure: retry (before first byte) or strategy A/B/C/D
                  '--> on end or cancel: budget.settle(actual) -> ledger row updated

reconciler (background): expires stale reservations, rebuilds Redis counters from Postgres
```

Postgres is the source of truth for money; Redis holds counters that are always
rebuildable from it. All money is `int64` micro-USD. The full design is in
[docs/design.md](docs/design.md).

## Guarantees

Each guarantee has one dedicated integration test (`-tags integration`, real
Redis and Postgres).

| # | Guarantee | Test |
|---|-----------|------|
| G1 | With reservation on, total settled spend never exceeds a tenant's budget, at any concurrency. | [`internal/api/budget_test.go`](internal/api/budget_test.go) `TestSpendNeverExceedsBudget` |
| G2 | A client disconnect cancels the upstream call within a bounded time (200 ms in the test). | [`internal/api/cancel_test.go`](internal/api/cancel_test.go) `TestDisconnectCancelsUpstream` |
| G3 | One idempotency key is charged at most once. | [`internal/api/budget_test.go`](internal/api/budget_test.go) `TestIdempotencyChargesOnce` |
| G4 | Memory per stream stays bounded when the client reads slowly or not at all. | [`internal/api/cancel_test.go`](internal/api/cancel_test.go) `TestMemoryPerStreamBounded` |
| G5 | Retries stay within the retry budget. | [`internal/api/retry_test.go`](internal/api/retry_test.go) `TestRetriesWithinBudget` |
| G6 | Limiter admissions stay within the limit plus the slack documented for the chosen Redis-down mode, measured over the outage window. After Redis recovers, its bucket has refilled during the outage and admits up to one extra burst in any mode (see [limiter.md](experiments/results/limiter.md)). | [`internal/limiter/limiter_test.go`](internal/limiter/limiter_test.go) `TestRedisDownModes` (and `TestAgainstOracle` for accuracy with Redis up) |

## Quick start

Requires Go 1.22+ and Docker.

```sh
make up      # Redis 7 (no persistence), Postgres 16, Toxiproxy

export DATABASE_URL='postgres://gateway:gateway@127.0.0.1:5432/gateway?sslmode=disable'
export REDIS_URL='redis://127.0.0.1:6379/0'

# A fake OpenAI-style provider (numbered tokens, 50 tokens/s):
go run ./cmd/fakeprovider -addr 127.0.0.1:9001 -tokens-per-sec 50 &

# One deployment pointing at it:
cat > deployments.yaml <<'EOF'
deployments:
  - name: fake-a
    adapter: openai
    base_url: http://127.0.0.1:9001
    model: gpt-small
    weight: 1
    price_in: 150      # micro-USD per 1,000 input tokens
    price_out: 600     # micro-USD per 1,000 output tokens
    max_context: 16000
EOF

# A tenant with a $5 budget and 600 requests/minute; prints its API key once:
KEY=$(go run ./cmd/gateway-admin create-tenant -id acme -budget 5000000 -rpm 600)

ADMIN_TOKEN=change-me go run ./cmd/gateway &

curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"gpt-small","stream":true,"max_tokens":8,"messages":[{"role":"user","content":"hi"}]}'
```

The response is OpenAI-style SSE ending in `data: [DONE]`. A failure after the
stream has started ends with `event: error` and no `[DONE]`; a failure before
it is a JSON error with 400 / 401 / 402 (budget) / 409 (idempotency key reused)
/ 429 (rate limit) / 502 (the upstream failed before the first byte:
`upstream_timeout`, `upstream_rate_limited`, `upstream_server_error`, ...) / 503
(no healthy deployment, or a store unavailable). Upstream errors carry a fixed
message; only a provider 4xx (`upstream_client_error`, 400) forwards the
provider's own message, with anything key-like removed, capped at 256 bytes,
and only when it is JSON or one line of plain text. A provider 401 or 403 means
the deployment's own key was refused: it is `upstream_auth_error` (502), counts
against that deployment's breaker and is retried on another deployment.
Send `Idempotency-Key: <key>` (at most 255 bytes) to make a request chargeable
at most once.

`GET /livez` answers 200 while the process is serving, without touching any
dependency; use it for liveness probes. `GET /readyz` (also served as
`/healthz`) reports Redis and Postgres reachability and answers 503 when
either is down; use it for readiness probes. `GET /metrics` serves
Prometheus metrics, and `GET /admin/deployments` (with
`Authorization: Bearer $ADMIN_TOKEN`) shows each deployment's breaker state,
weight and latency. See [`deployments.example.yaml`](deployments.example.yaml)
for a two-deployment setup.

## Configuration

Deployments come from the YAML file named by `DEPLOYMENTS`. Each entry takes
`name`, `adapter` (`openai`), `base_url`, `model` (the name clients ask for),
`upstream_model` (defaults to `model`), `weight`, `price_in` / `price_out`
(micro-USD per 1,000 tokens), `max_context` and, for providers that need a key,
`api_key_env`: the name of an environment variable that holds the key. The key
is read at startup and sent as `Authorization: Bearer <key>`; startup fails if
the variable is named but empty. Keys never go in the YAML file, and they are
redacted from logs, errors and `/admin/deployments`. Unknown fields are
rejected, so a typo fails at startup.

```yaml
  - name: openai-mini
    adapter: openai
    base_url: https://api.openai.com
    model: gpt-small
    upstream_model: gpt-4o-mini
    api_key_env: OPENAI_API_KEY
    # ...
```

Everything else is an environment variable:

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | (required) | Postgres connection string. Migrations run at startup. |
| `REDIS_URL` | `redis://localhost:6379` | Redis for limiter buckets and budget counters. |
| `DEPLOYMENTS` | `deployments.yaml` | Path of the deployments file. |
| `GATEWAY_LISTEN` | `:8080` | Listen address. |
| `ADMIN_TOKEN` | (empty) | Bearer token for `/admin/deployments`; empty disables the endpoint. |
| `FAILOVER_STRATEGY` | `A` | Mid-stream failover strategy: `A`, `B`, `C` or `D` (see below). |
| `FAILOVER_OVERRIDES` | (empty) | Per-model strategy, e.g. `gpt-small=C,gpt-big=D`. |
| `HOLD_BACK_N` | `8` | Chunks strategy D holds back before the first flush. |
| `STREAM_CHAN_SIZE` | `64` | Bounded channel between upstream reader and client writer, in chunks. |
| `WRITE_TIMEOUT` | `10s` | Per-chunk client write deadline; a client that does not drain within it is disconnected. |
| `FIRST_BYTE_TIMEOUT` | `5s` | Upstream time to first byte before the attempt counts as failed. |
| `IDLE_TIMEOUT` | `10s` | Upstream idle time between chunks before the attempt counts as failed. |
| `RESERVATION_TTL` | `15m` | How long a budget reservation lives before the reconciler expires it (charging it in full until a late settle corrects it). |
| `BUDGET_RESERVATION` | `true` | `false` switches to check-then-spend (no reservation). For experiments; tenants can overspend. |
| `LIMITER_MODE` | `fail_closed` | Limiter behaviour while Redis is down: `fail_open`, `fail_closed` or `local_fraction`. |
| `GATEWAY_INSTANCES` | `1` | Instance count used by `local_fraction` to split each tenant's limit. |
| `RETRY_RATIO` | `0.2` | Retries in a 10s window may not exceed this fraction of first attempts… |
| `RETRY_FLOOR` | `3` | …plus this many per second. |
| `ROUTING` | `weighted` | `weighted` (random by weight) or `ewma` (lowest smoothed time to first token). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | (empty) | OTLP/HTTP collector base URL, e.g. `http://127.0.0.1:4318` (`/v1/traces` is appended). Empty turns tracing off. |
| `OTEL_SERVICE_NAME` | `llm-gateway` | `service.name` on exported spans. |
| `OTEL_EXPORTER_OTLP_HEADERS` | (empty) | Headers for the OTLP exporter, e.g. `authorization=Bearer <token>` for a hosted collector (read by the OpenTelemetry SDK). |
| `OTEL_RESOURCE_ATTRIBUTES` | (empty) | Extra resource attributes on every span, e.g. `deployment.environment=prod` (read by the OpenTelemetry SDK). |
| `BREAKER_WINDOW` | `10s` | Rolling window over which a deployment's failure ratio is measured. |
| `BREAKER_MIN_REQUESTS` | `5` | Requests the window must hold before the failure ratio can open the breaker. |
| `BREAKER_FAILURE_RATIO` | `0.5` | Failure ratio, in (0, 1], that opens the breaker. A 429 opens it immediately. |
| `BREAKER_COOLDOWN` | `10s` | First open period; it doubles after each failed recovery. |
| `BREAKER_MAX_COOLDOWN` | `2m` | Cap on the open period. Must be at least `BREAKER_COOLDOWN`. |
| `BREAKER_PROBES` | `3` | Half-open probes admitted after the cooldown; all must succeed to close. |

Each deployment has its own circuit breaker, tuned with the `BREAKER_*`
variables above. The defaults suit low error rates; when two or more
deployments fail at 30% or more each, they trip on early noise and recovery
stalls (see the fallback results below). Raising `BREAKER_MIN_REQUESTS` and
`BREAKER_FAILURE_RATIO`, or lowering `BREAKER_PROBES`, keeps fallback working
under heavier faults. Retry backoff is full jitter, base 50 ms, cap 1 s.

## Failover strategies

Failures before the upstream sends anything are ordinary retries on another
deployment (under the retry budget) whatever the strategy. The strategies
decide what happens once an upstream stream has opened and then fails.

**A — error frame.** Send `event: error` and close. The client keeps what it
has and knows it is incomplete. Nothing is retried after the first byte.

**B — restart if nothing flushed.** Like A, but if the upstream failed before
anything was flushed to the client (the writer can lag the reader), restart
the request on a fallback deployment. In practice the window is tiny, so B
behaves like A.

**C — continuation splice.** Call a fallback with the original messages plus
the text already sent as an assistant prefix, and splice its stream on. Overlap
is removed by finding the longest suffix of the sent text that is a prefix of
the continuation, bounded to 200 bytes. The continuation's `max_tokens` is
what the client still has coming plus an allowance for that overlap (the sent
tokens that fit in the 200 bytes, within the fallback's context), and the
client's stream is trimmed to its original `max_tokens`. A fallback that
repeats nothing can therefore generate up to the allowance in tokens that are
billed but not shown. The reservation is extended for the
continuation first; if that is refused, C behaves as A.

**D — hold back N chunks.** Buffer the first N chunks (default 8) before
flushing anything. A failure inside that window restarts silently on a
fallback; after it, behave as A. Costs time to first token on every request.

Measured with the primary dropping its connection after k tokens and a healthy
fallback ([full results](experiments/results/strategies.md)):

Fake provider: 20 ms to first token, 200 tokens/s, `max_tokens` 24, 400 requests per row, 20 concurrent clients; prices 1000/4000 µ$ per 1k tokens in/out (the no-fault request costs 100 µ$). k is the token after which the primary drops the connection (— is no fault). *success*: `[DONE]` and no error frame; *garbled*: the client text is not exactly `tok0001 … tokNNNN`; *duplicated*: a token number appears twice; *complete*: all 24 tokens arrived. Extra TTFT (median) and extra cost (mean, from the ledger) are against strategy A with no fault. TTFT differences of a few milliseconds are noise.

| k | strategy | fallback | success % | garbled % | duplicated % | complete % | extra TTFT ms | extra cost µ$ | n |
|---|---|---|---|---|---|---|---|---|---|
| — | A | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | 0.0 | 0.0 | 400 |
| — | B | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | -2.0 | 0.0 | 400 |
| — | C | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | -0.6 | 0.0 | 400 |
| — | D | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | 34.5 | 0.0 | 400 |
| 2 | A | continues cleanly | 0.0 | 0.0 | 0.0 | 0.0 | 0.8 | -15.0 | 400 |
| 2 | B | continues cleanly | 0.0 | 0.0 | 0.0 | 0.0 | -0.0 | -15.0 | 400 |
| 2 | C | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | -0.6 | 81.1 | 400 |
| 2 | D | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | 94.3 | 85.0 | 400 |
| 2 | C | repeats last 2 tokens | 100.0 | 0.0 | 0.0 | 0.2 | -2.0 | 81.0 | 400 |
| 2 | C | restates from tok0001 | 100.0 | 0.0 | 0.0 | 0.0 | -2.3 | 81.0 | 400 |
| 6 | A | continues cleanly | 0.0 | 0.0 | 0.0 | 0.0 | 3.7 | 17.0 | 400 |
| 6 | B | continues cleanly | 0.0 | 0.0 | 0.0 | 0.0 | 1.2 | 17.0 | 400 |
| 6 | C | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | -1.4 | 165.8 | 400 |
| 6 | D | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | 114.5 | 134.0 | 400 |
| 6 | C | repeats last 2 tokens | 100.0 | 0.0 | 0.0 | 0.0 | -2.8 | 166.0 | 400 |
| 6 | C | restates from tok0001 | 100.0 | 0.0 | 0.0 | 0.0 | -2.6 | 166.0 | 400 |
| 12 | A | continues cleanly | 0.0 | 0.0 | 0.0 | 0.0 | -2.0 | 17.0 | 400 |
| 12 | B | continues cleanly | 0.0 | 0.0 | 0.0 | 0.0 | 0.5 | 17.0 | 400 |
| 12 | C | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | -2.9 | 190.0 | 400 |
| 12 | D | continues cleanly | 0.0 | 0.0 | 0.0 | 0.0 | 39.5 | 17.0 | 400 |
| 12 | C | repeats last 2 tokens | 100.0 | 0.0 | 0.0 | 0.0 | -3.1 | 190.0 | 400 |
| 12 | C | restates from tok0001 | 100.0 | 0.0 | 0.0 | 0.0 | -2.5 | 190.0 | 400 |

Past the 200-byte splice bound (`max_tokens` 64, drop after 30 tokens = 240 bytes sent), against a no-fault baseline at the same length:

| k | strategy | fallback | success % | garbled % | duplicated % | complete % | extra TTFT ms | extra cost µ$ | n |
|---|---|---|---|---|---|---|---|---|---|
| 30 | C | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | -5.6 | 422.0 | 400 |
| 30 | C | repeats last 2 tokens | 100.0 | 0.0 | 0.0 | 0.0 | -5.4 | 422.0 | 400 |
| 30 | C | restates from tok0001 | 100.0 | 100.0 | 100.0 | 0.0 | -6.1 | 422.0 | 400 |

These tables predate the overlap allowance in strategy C. With it, the C rows
that repeat or restate within the splice bound return complete answers, and C
costs more: up to 25 extra output tokens here.
`TestStrategyCCompleteDespiteOverlap` covers the behaviour; `bash
experiments/run.sh strategies` measures it again.

What this shows:

- **A and B** end every faulted stream with an error frame (0% success, nothing garbled). B never differed from A: the client writer kept up with the reader, so nothing was ever "received but not yet flushed".
- **D** hides a failure inside its hold-back window (k = 2, 6: 100% success) at the price of about 35 ms extra TTFT on *every* request and about 95–115 ms when it restarts. A failure after the window (k = 12) is an error frame, as with A.
- **C** completes every stream with a clean fallback, at no TTFT cost, but costs the most: the fallback is charged the original prompt plus the whole sent prefix as input, and the dropped attempt is charged at the byte length of its text (no usage chunk arrived).
- **C with a fallback that overlaps** (re-emits the last 2 tokens) is never garbled: the splice removes the overlap. In this run the answer came back 2 tokens short, because the repeated tokens counted against the continuation's `max_tokens`; the allowance fixes that.
- **C with a fallback that restates from the start** is clean while the sent text fits the 200-byte splice bound (the whole restatement is recognised as overlap and cut); it was short by the length of the prefix, which the allowance also fixes. **Past the bound it duplicates on every request** (100% garbled and duplicated): the splice cannot see the overlap and the client receives the answer twice. Strategy C is only as good as the fallback's willingness to continue rather than restate.

## Experiment results

All numbers below come from the committed results files, produced by
`make experiments` on one Windows 11 laptop (Intel i7-13620H, 16 threads, Go
1.27); the method for each is in [experiments/README.md](experiments/README.md).

- **Budget overshoot** ([overshoot.md](experiments/results/overshoot.md)). Budget 30,000 µ$, clients sending until their first 402, 3 trials per cell. With reservation on, Σ settled was 29,694 µ$ at every concurrency from 1 to 500: zero overshoot. With reservation off (check-then-spend) the overshoot was 1.9% at concurrency 1, 10% at 10, 49% at 50 and 136% at 200 (worst trial 45,852 µ$ over). At 500 it fell back to 25%: admissions queue on the Postgres connection pool (32 connections here), so early requests settle and turn the budget negative while later ones are still waiting for a connection. Overshoot without reservation depends on such incidental timing; with reservation it is zero by construction (G1).
- **Limiter accuracy** ([limiter.md](experiments/results/limiter.md)). With Redis up the Lua bucket matched an exact oracle exactly (129 of 275 admitted, oracle 129). During a 5 s outage at 2.5× the limit: `fail_open` admitted 75 more than the oracle, `fail_closed` none (126 requests got 503), `local_fraction` with two instances 17 more (even traffic) and 9 more (80/20 traffic), inside its documented bound of 20. Because decisions made without Redis do not drain the Redis bucket, it refills during the outage, and the first second after recovery admits up to one extra full burst (+20 here) that the documented slack does not cover. For `fail_open` and `local_fraction` that burst comes on top of the outage overshoot (`local_fraction`: +17 then +20). For `fail_closed` it only returns capacity that went unused during the outage.
- **Fallback** ([fallback.md](experiments/results/fallback.md)). 503s before the first byte at rate p on each of two deployments, 100 requests/s. At p = 10% and 20% the fallback lifts success from 90% / 79% to 99% / 96%, matching 1 − p². At p ≥ 30% the default breakers do more harm than good: they trip on early noise (5 requests at ≥ 50% failures), half-open recovery needs 3 of 3 probes to succeed, and in the committed run success collapsed to about 1% with ~98% of requests answered `no_healthy_deployment` (one run per cell; how sharp the collapse is depends on timing and varies between runs). With breakers that never open, success follows the retry budget (85% / 75% / 61% at p = 30 / 40 / 50%), as the 20% retry ratio predicts.
- **Little's Law** ([littles.md](experiments/results/littles.md)). Mean `gateway_active_streams` over λ × W(client) was 0.94, 0.95 and 0.91 at 50, 200 and 500 requests/s: the gauge agrees with throughput × latency within the time spent outside its bracket (auth, limiter and reservation happen before it starts counting).
- **Added latency** ([latency.md](experiments/results/latency.md), Go driver, 50 concurrent streams). The streaming path itself (proxy, router, SSE, no Redis/Postgres) adds 1.5 ms at p50 and 5 ms at p95 to time to first token. The full gateway adds 34 ms at p50 and 104 ms at p95 in the committed run, most likely the budget reservation's Postgres transaction before the upstream call (this split was not measured separately); across six runs on this machine that p50 ranged from 13 to 50 ms while the proxy-only figure stayed at 1.2–1.6 ms. Postgres here runs in Docker Desktop's VM; on a host with fast commits expect the low end. The k6 run ([latency-k6.md](experiments/results/latency-k6.md)) shows the same pattern with the container network hop on top.
- **Concurrent streams** ([concurrency.md](experiments/results/concurrency.md)). 5,000 slow streams (1 token/s, 60 s each) opened over a minute: all 5,000 completed, 4,916 were active at once, and heap in use was 287 MiB, about 57 KiB per stream above idle. The k6 run ([concurrency-k6.md](experiments/results/concurrency-k6.md)) reached 4,976 concurrent streams at about 55 KiB each.

## Operating notes

- **Redis must run without persistence, and budget Redis clients without
  retries.** Both protect G1. A Redis restored from a dump holds stale budget
  counters above the Postgres truth while the `budget:gen` marker survives, so
  nothing would trigger a rebuild; an empty Redis is detected and rebuilt from
  the ledger. Budget refunds are `INCRBY`, which is not idempotent: a client
  that re-sends a command whose reply was lost could apply a refund twice. The
  gateway builds its client with `MaxRetries: -1`; keep it that way.
- **`RESERVATION_TTL` should exceed the longest request.** The reconciler
  expires a reservation older than the TTL and charges it in full. If the
  stream was still running, its settle later corrects the expired row and
  refunds the unused part, and `gateway_budget_late_settle_total` counts it;
  the tenant is overcharged only in between, or for good if the gateway
  crashed. A rising late-settle count means the TTL is too short: size it from
  `FIRST_BYTE_TIMEOUT`, the largest `max_tokens` and the slowest token rate.
- **`/metrics` is unauthenticated.** It exposes request counts, budget totals
  and breaker states. Bind it to a private network or put it behind a proxy.
- **Budget changes to an existing tenant** made directly in Postgres reach
  Redis only on the next rebuild (when `budget:gen` is missing). To apply them
  now, run `DEL budget:gen` in Redis: the next request rebuilds every tenant's
  counter from the ledger.
- **Tracing is optional.** With `OTEL_EXPORTER_OTLP_ENDPOINT` unset the tracer
  is the OpenTelemetry no-op and nothing is exported. With it set, spans are
  batched to that collector over OTLP/HTTP, and an incoming W3C `traceparent`
  becomes the parent. Each request gets a `chat` server span (tenant ID, never
  the API key; `gen_ai.request.model`; `gateway.outcome` = `ok`,
  `client_cancel` or the error type, with Error status on failure) and one
  `attempt` client span per upstream try, retries and failover restarts or
  continuations included (`gen_ai.system`, upstream `gen_ai.request.model`,
  `gateway.deployment`, `gen_ai.usage.input_tokens` / `output_tokens` when the
  upstream reports usage, `gateway.failover.strategy` / `.kind` on failover).
  Pinned to `go.opentelemetry.io/otel` v1.32.0 (otel, sdk, trace and the
  `otlptracehttp` exporter), the newest release that leaves this module's
  `go 1.22` directive alone (v1.33 to v1.35 declare `go 1.22.0`, which
  `go get` copies into go.mod); attribute names come from `semconv/v1.27.0`.

## Limitations

- One dialect: OpenAI chat-completions SSE, upstream and downstream. No
  translation to other provider APIs.
- No admin UI and no tenant management API. `cmd/gateway-admin` creates
  tenants, changes a budget (`set-budget -id acme -budget 9000000`, needs
  `REDIS_URL` as well as `DATABASE_URL`; running gateways apply it on the
  tenant's next request) and replaces an API key (`rotate-key -id acme`; the
  old key keeps working for up to 30 seconds while gateways still cache it).
- A limiter call waits at most 200 ms for Redis, even on one that accepts
  connections but never answers. In `fail_open` / `local_fraction`, three
  failures in a row make the limiter skip Redis and try it only once a second,
  so an outage does not slow every request and recovery is noticed within
  about a second. `fail_closed` tries Redis every time. Budget reservations
  are separate: they need Redis in every mode, give its script 500 ms and then
  fail closed with 503.
- Drift between Redis budget counters and the ledger after a Redis blip (a
  refund that failed after the ledger settled leaves Redis low, which refuses
  money the tenant has) only heals on a rebuild. To heal it by hand, run
  `DEL budget:gen` in Redis; the next request rebuilds every counter from
  Postgres.
- The gateway keeps the text of each streamed answer in memory until the stream
  ends, to settle its cost and to continue it on another deployment. Memory per
  stream therefore also grows with the answer's length, which `max_tokens`
  limits. A client that stops reading adds only the bounded queue on top.
- A stream that ends without a usage chunk is settled at its input estimate
  plus the byte length of the text received. That is a safe upper bound but
  usually exceeds the token-based reservation, so it is capped at the
  reservation: such a tenant is usually charged the full reservation. Only
  provider-reported usage above the reservation counts in
  `gateway_budget_settle_over_reserve_total`.

## Development

```sh
make test     # go test -race ./...
make itest    # go test -race -p 1 -tags integration ./...; needs `make up` and the env vars above,
              # plus TOXIPROXY_URL=http://127.0.0.1:8474 and TOXIPROXY_REDIS_ADDR=127.0.0.1:26379;
              # packages run serially (-p 1): they share one Redis DB
make experiments
```

## License

MIT. See [LICENSE](LICENSE).
