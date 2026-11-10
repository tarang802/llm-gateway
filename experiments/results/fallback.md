_Run 2026-11-10 06:21 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `go run ./experiments/cmd/fallback`._

Each deployment answers 503 before the first byte with probability p (independent per deployment, seeded). Open-loop load of 100 requests/s for 10s per cell (1000 requests). Default breaker (opens at ≥50% failures over ≥5 requests in 10s, 10s cooldown) and default retry budget (retries ≤ 20% of first attempts + 3/s over a 10s window). Success = stream ended with `[DONE]`.

| fault rate p | ideal, one deployment (1−p) % | ideal, with fallback (1−p²) % | one deployment % | with fallback % | with fallback, retry budget off % | with fallback, breakers never open % |
|---|---|---|---|---|---|---|
| 0% | 100.0 | 100.0 | 100.0 | 100.0 | 100.0 | 100.0 |
| 10% | 90.0 | 99.0 | 90.1 | 99.1 | 98.6 | 99.3 |
| 20% | 80.0 | 96.0 | 78.9 | 96.2 | 96.4 | 96.1 |
| 30% | 70.0 | 91.0 | 68.7 | 0.7 (503: 99.0) | 69.5 | 85.4 |
| 40% | 60.0 | 84.0 | 0.5 (503: 99.2) | 1.1 (503: 98.3) | 0.9 (503: 98.7) | 74.6 |
| 50% | 50.0 | 75.0 | 1.4 (503: 97.2) | 1.5 (503: 97.2) | 3.9 (503: 92.8) | 61.0 |

In brackets: the share of requests answered 503 `no_healthy_deployment` because no breaker admitted traffic. The default retry budget pays for retries on at most 20% of first attempts plus 30 per 10s window (about 23% of requests at this rate). "Retry budget off" sets the ratio to 100; "breakers never open" keeps the default retry budget but makes the breakers ignore failures.
