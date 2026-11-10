_Run 2026-11-10 06:40 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `go run ./experiments/cmd/overshoot`._

Budget 30000 µ$ per tenant. Each request reserves 311 µ$ and settles 294 µ$ (fake: 50ms to first token, 100 tokens/s, 10 tokens). c clients each send requests back to back until their first 402; Σ settled is read from the ledger (settled + expired rows) after every reservation closed. Mean of 3 trials, fresh schema and tenant per trial.

| concurrency | reservation | admitted | Σ settled µ$ | overshoot µ$ | overshoot % | worst trial overshoot µ$ |
|---|---|---|---|---|---|---|
| 1 | on | 101.0 | 29694 | 0 | 0.0 | 0 |
| 1 | off | 104.0 | 30576 | 576 | 1.9 | 576 |
| 10 | on | 101.0 | 29694 | 0 | 0.0 | 0 |
| 10 | off | 112.3 | 33026 | 3026 | 10.1 | 3222 |
| 50 | on | 101.0 | 29694 | 0 | 0.0 | 0 |
| 50 | off | 152.3 | 44786 | 14786 | 49.3 | 14982 |
| 200 | on | 101.0 | 29694 | 0 | 0.0 | 0 |
| 200 | off | 241.0 | 70854 | 40854 | 136.2 | 45852 |
| 500 | on | 101.0 | 29694 | 0 | 0.0 | 0 |
| 500 | off | 127.3 | 37436 | 7436 | 24.8 | 9690 |

Worst overshoot across all trials: reservation on 0 µ$, reservation off 45852 µ$.
