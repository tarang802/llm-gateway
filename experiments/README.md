# Experiments

Each experiment is a program under `experiments/cmd/<name>` that prints a
Markdown table to stdout, or a k6 script under `experiments/k6`.
`make experiments` (or `bash experiments/run.sh [names...]` where `make` is not
installed) runs them and writes `experiments/results/<name>.md`. The first
line of every results file records the date, host, Go version and command.
The results in this directory are committed exactly as the programs wrote
them.

Prerequisites: the local stack (`make up`), Go, and Docker for the k6 runs.
The programs default to the stack's addresses (`DATABASE_URL`, `REDIS_URL`,
`TOXIPROXY_URL`, `TOXIPROXY_REDIS_ADDR` override them). Each in-process
experiment creates its own Postgres schema (`xp_<random>`) and drops it at
the end, and uses fresh tenant ids, so runs do not see each other's data.

| results file | program | drives | why that way |
|---|---|---|---|
| [strategies.md](results/strategies.md) | `cmd/strategies` | in-process gateway, real Redis + Postgres | Two seeded fake providers per row (a faulty primary, a fallback with the overlap options) and the real budget manager, so cost is what the ledger settled. Fresh servers per row keep rows independent. |
| [overshoot.md](results/overshoot.md) | `cmd/overshoot` | in-process gateway, real Redis + Postgres | Needs a fresh schema and tenant per trial and Σ settled read straight from the ledger. |
| [limiter.md](results/limiter.md) | `cmd/limiter` | `internal/limiter` directly, Redis through Toxiproxy | The oracle needs each decision's timestamp, and the outage must start and end at known times; two `Limiter` objects stand in for two gateway instances. |
| [fallback.md](results/fallback.md) | `cmd/fallback` | in-process gateway, no Redis/Postgres | Routing, breakers and the retry budget only. Fault decisions are seeded per deployment. |
| [littles.md](results/littles.md) | `cmd/littles` | in-process gateway, full path, real Redis + Postgres | Samples `gateway_active_streams` from the gateway's own `/metrics` at a fixed interval. |
| [latency.md](results/latency.md) | `cmd/latency` | `cmd/fakeprovider` + `cmd/gateway` binaries over loopback, plus an in-process proxy-only gateway | The latency comparison is the number most sensitive to the load generator's own network path; a Go driver on the same host keeps that path identical for both targets. |
| [latency-k6.md](results/latency-k6.md) | `k6/latency.js` | same binaries, k6 in a container | The k6 version of the same comparison. |
| [concurrency.md](results/concurrency.md) | `cmd/concurrency` | same binaries, Go driver over loopback | Ramp to 5,000 held streams and sample `/metrics`; outcomes per stream are recorded. |
| [concurrency-k6.md](results/concurrency-k6.md) | `k6/concurrency.js` | same binaries, k6 in a container | The k6 version of the same ramp. |

## Notes on method

- **k6 runs in a container** (`grafana/k6:0.54.0`) and reaches the binaries on
  the host through `host.docker.internal`. On Docker Desktop that path goes
  through Docker's user-space port forwarding, which adds latency and jitter
  to every request. Both targets in `latency-k6.md` pay it, so the difference
  is still meaningful, but the absolute numbers and the tail are inflated; the
  Go driver's numbers in `latency.md` are the ones to quote.
- **k6 cannot see SSE frames**, so its TTFT is `http_req_waiting` (time to the
  first response byte). The fake provider writes its headers together with
  its first token, and the gateway writes its headers when it forwards the
  first chunk, so the two coincide. Its total (`http_req_duration`) lasts
  until the response body ends, which for the gateway includes the budget
  settle after `[DONE]`. The Go driver stops its clock at `[DONE]`.
- **Accept backlog on Windows.** Windows client editions cap a listener's
  accept backlog at 200, so several hundred simultaneous connects are partly
  refused before the server sees them. The Go client used by the in-process
  experiments retries a refused TCP connect for up to fifteen seconds; the
  request itself is never retried.
- **The strategies experiment opens the retry budget wide** (ratio 1) and
  makes the breakers ignore drops, so every request meets the fault and may
  fail over once. It measures the strategies; the fallback experiment
  measures the retry budget and breakers.
- **Cost of a dropped attempt.** A stream that dies has no usage chunk, so
  the gateway settles it at the input estimate plus the byte length of the
  text received (both upper bounds on tokens). For the fake's 8-byte tokens
  that is 8× the true output token count, which is why every failover row
  costs noticeably more than the no-fault baseline.
- **In-process gateways** are assembled from the same packages as
  `cmd/gateway` (see `internal/xp`), without the reconciler. Like the binary,
  they keep idle upstream connections for reuse (up to 10,000 per host
  in process, 256 in `cmd/gateway`).
- **Run-to-run variance of the full-path latency.** The full gateway reserves
  budget in a Postgres transaction before every upstream call, and Postgres
  here runs inside Docker Desktop's VM. Across six runs of `cmd/latency` on
  the same machine the full gateway's added TTFT at p50 ranged from 13 ms to
  50 ms, while the proxy-only figure stayed between 1.2 and 1.6 ms and the
  direct numbers did not move. A Postgres round trip measured 0.5 ms between
  runs; the likely source is commit (WAL flush) latency on the VM's virtual
  disk, which was not measured. The committed file is the last run.
- **Overshoot clients open their connection first** (a `GET /healthz` before
  the start barrier), so the burst is not throttled by the accept backlog.
  At concurrency 500 the admissions still queue on the 32-connection
  Postgres pool, which is why the reservation-off overshoot is lower there
  than at 200.
- **Earlier k6 concurrency attempts** (before the gateway kept idle upstream
  connections) completed only 23–41% of streams: k6 saw connection refusals
  through the Docker port forward and the gateway saw clients disappear. The
  committed run, after that change, completed 100%. Before the change, the
  Go driver completed 5,000 of 5,000 when run on its own but lost 994 streams
  to transport errors when started right after the latency run had filled
  the host with TIME_WAIT sockets; after it, 5,000 of 5,000.
