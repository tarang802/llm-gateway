_Run 2026-11-10 06:48 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `docker run --rm grafana/k6:0.54.0 run experiments/k6/concurrency.js`._

k6 in a grafana/k6 container on Docker Desktop, through host.docker.internal: ramp to 5000 VUs over 120s, hold 45s. Each VU holds one stream from a fake provider that emits 1 token/s for 60 tokens. One probe VU scrapes /metrics every second; the row is the sample with the most active streams.

| target VUs | peak gateway_active_streams | heap in use at peak (MiB) | heap / active stream (KiB) | heap idle (MiB) | (heap − idle) / active stream (KiB) | streams completed % | stream requests |
|---|---|---|---|---|---|---|---|
| 5000 | 4976 | 302.1 | 62.2 | 33.5 | 55.3 | 100.00 | 8818 |
