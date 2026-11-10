_Run 2026-11-10 06:46 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `docker run --rm grafana/k6:0.54.0 run experiments/k6/latency.js`._

k6 in a grafana/k6 container on Docker Desktop, reaching the binaries on the host through host.docker.internal. 50 constant VUs per target for 60s, targets run one after the other. Requests stream 20 tokens. TTFT = http_req_waiting (time to first response byte), total = http_req_duration (until the response body ends, which for the gateway includes the budget settle after `[DONE]`). Both targets pay the same container-to-host hop.

| target | requests | completed % | TTFT p50 ms | TTFT p95 ms | TTFT p99 ms | total p50 ms | total p95 ms | total p99 ms |
|---|---|---|---|---|---|---|---|---|
| fake provider (direct) | 18938 | 100.00 | 26.50 | 68.23 | 121.39 | 139.55 | 256.99 | 374.40 |
| gateway (full) | 9785 | 100.00 | 85.18 | 181.23 | 269.07 | 290.03 | 458.08 | 579.67 |
| added by gateway | | | +58.68 | +113.00 | +147.68 | +150.47 | +201.10 | +205.28 |
