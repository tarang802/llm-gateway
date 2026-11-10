_Run 2026-11-10 06:23 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `go run ./experiments/cmd/littles`._

Full request path in process: API-key auth (Postgres, cached), Redis limiter, budget reserve/settle (Postgres + Redis), proxy to the fake provider (50ms to first token, 200 tokens/s, 20 tokens). Open-loop arrivals at a fixed rate; 3s warm-up, then a 30s window. L is the mean of gateway_active_streams scraped from /metrics every 50ms. λ is completed requests per second in the window. W(client) is the mean client-side time from send to `[DONE]`; W(handler) is the mean of gateway_stream_duration_seconds over the window.

| offered rps | λ (req/s) | L (mean active streams) | W client ms | W handler ms | λ·W client | L / λ·W client | λ·W handler | L / λ·W handler | samples | requests |
|---|---|---|---|---|---|---|---|---|---|---|
| 50 | 50.0 | 7.52 | 160.7 | 168.4 | 8.04 | 0.936 | 8.42 | 0.893 | 600 | 1500 |
| 200 | 200.0 | 29.62 | 155.5 | 160.9 | 31.09 | 0.953 | 32.17 | 0.921 | 600 | 5999 |
| 500 | 494.3 | 79.99 | 177.3 | 186.8 | 87.63 | 0.913 | 92.34 | 0.866 | 597 | 14829 |

The gauge brackets only the proxied part of a request: it is incremented after auth, rate limiting and the budget reservation, and decremented before the settle. W(client) runs from send to `[DONE]` and so includes auth, limiter and reservation but not the settle; W(handler) also includes the settle, which runs after the client has its `[DONE]`. A ratio a few percent below 1 is therefore expected: it is the time spent outside the bracket.
