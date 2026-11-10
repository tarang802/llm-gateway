_Run 2026-11-10 06:11 IST on Windows 11 Home Single Language, 13th Gen Intel(R) Core(TM) i7-13620H, 16 threads, go1.27.3. Command: `go run ./experiments/cmd/strategies`._

Primary drops the connection after k content tokens (k = — is the no-fault baseline); the fallback is healthy. Fake: 20ms to first token, 200 tokens/s, max_tokens 24. Prices 1000/4000 µ$ per 1k tokens in/out on both deployments. 20 concurrent clients, 400 requests per row. Extra TTFT (median) and extra cost (mean) are against strategy A with no fault (TTFT 33.7 ms, cost 100.0 µ$).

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

Past the splice bound: max_tokens 64, drop after k = 30 tokens (240 bytes already sent, above the 200-byte bound). Baseline is strategy A with no fault at max_tokens 64.

| k | strategy | fallback | success % | garbled % | duplicated % | complete % | extra TTFT ms | extra cost µ$ | n |
|---|---|---|---|---|---|---|---|---|---|
| — | A | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | 0.0 | 0.0 | 400 |
| 30 | C | continues cleanly | 100.0 | 0.0 | 0.0 | 100.0 | -5.6 | 422.0 | 400 |
| 30 | C | repeats last 2 tokens | 100.0 | 0.0 | 0.0 | 0.0 | -5.4 | 422.0 | 400 |
| 30 | C | restates from tok0001 | 100.0 | 100.0 | 100.0 | 0.0 | -6.1 | 422.0 | 400 |

success: the stream ended with `[DONE]` and no error frame. garbled: the client text is not exactly `tok0001 … tokNNNN` for some N (a gap, repeat or fragment). duplicated: a token number appears twice. complete: all max_tokens tokens arrived in order. TTFT is the median time to the first content token over requests that received one. Cost is the mean settled micro-USD per request from the ledger, including attempts that failed (a dropped attempt has no usage chunk, so it is charged its input estimate plus the byte length of the text it produced).
