_Run 2026-11-10 06:46 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `go run ./experiments/cmd/concurrency`._

Go driver on the same host over loopback against the cmd/gateway binary. Starts one stream every 12ms until 5000 are open (ramp 1m0s); each stream lasts about 60 s (the slow fake provider emits 1 token/s). /metrics is scraped every second; the row is the sample with the most active streams. Heap idle is the scrape before the ramp.

| streams opened | peak gateway_active_streams | heap in use at peak (MiB) | heap / active stream (KiB) | heap idle (MiB) | (heap − idle) / active stream (KiB) | outcomes |
|---|---|---|---|---|---|---|
| 5000 | 4916 | 287.2 | 59.8 | 12.5 | 57.2 | completed 5000 |
