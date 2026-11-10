_Run 2026-11-10 07:08 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `go run ./experiments/cmd/latency`._

Go load driver on the same host over loopback. 50 closed-loop virtual users per target for 1m0s, targets run one after another. Each request streams 20 tokens from the fake provider; TTFT is send to the first content byte, total is send to `[DONE]`. `gateway (full)` is the cmd/gateway binary: API-key auth (cached), Redis rate limiter, budget reservation in Postgres + Redis before the upstream call. `gateway (proxy only)` is the same proxy, router and SSE path in process with auth, limiter and budget left out.

| target | requests | failed | TTFT p50 ms | TTFT p95 ms | TTFT p99 ms | total p50 ms | total p95 ms | total p99 ms |
|---|---|---|---|---|---|---|---|---|
| fake provider (direct) | 24989 | 0 | 21.21 | 25.11 | 32.72 | 117.16 | 132.94 | 173.59 |
| gateway (proxy only) | 24422 | 0 | 22.70 | 30.12 | 38.89 | 120.25 | 137.29 | 159.36 |
| gateway (full) | 16718 | 0 | 54.99 | 129.17 | 198.00 | 168.13 | 279.29 | 380.18 |
| added by proxy only |  |  | +1.50 | +5.01 | +6.16 | +3.09 | +4.35 | -14.23 |
| added by full gateway |  |  | +33.78 | +104.06 | +165.27 | +50.97 | +146.35 | +206.59 |
