_Run 2026-11-10 06:17 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `go run ./experiments/cmd/limiter`._

One tenant, limit 600 rpm (10/s), burst 20. Offered load 25 requests/s for 11s: Redis up 3s, cut through Toxiproxy for 5s, up again for 3s. Each request is an independent goroutine fired on schedule; with more than one instance, requests are dealt to separate Limiter objects (one per simulated gateway instance, GATEWAY_INSTANCES = 2) in the given proportion. The oracle is one exact token bucket fed every decision's timestamp (midpoint of the call), as if a single perfect limiter had seen all traffic.

| scenario | requests | admitted | oracle | error % | Δ during outage | Δ after recovery | 503 (unavailable) | documented slack (outage) | within slack (outage window) |
|---|---|---|---|---|---|---|---|---|---|
| Redis up throughout | 275 | 129 | 129 | +0.0 | — | — | 0 | ±1 (timing) | yes |
| fail_open | 275 | 224 | 129 | +73.6 | +75 | +20 | 0 | unbounded | n/a |
| fail_closed | 275 | 98 | 129 | -24.0 | -51 | +20 | 126 | 0 | yes |
| local_fraction, 2 instances, even 50/50 | 275 | 166 | 129 | +28.7 | +17 | +20 | 0 | ≤ +20 | yes |
| local_fraction, 2 instances, uneven 80/20 | 275 | 158 | 129 | +22.5 | +9 | +20 | 0 | ≤ +20 | yes |

error % is (admitted − oracle) / oracle over the whole run; Δ is admitted − oracle among the decisions made during the outage and after Redis came back. Documented slack (design §3): fail_open is unbounded while Redis is down; fail_closed admits nothing extra (it rejects instead, counted as 503); local_fraction admits at most one local burst ⌈burst / instances⌉ per instance beyond the oracle, so the bound here is instances × ⌈burst / instances⌉. The Δ after recovery is not covered by the documented slack: decisions made without Redis do not consume the Redis bucket, so it refills during the outage and admits up to one more full burst when Redis returns, whatever the mode.
