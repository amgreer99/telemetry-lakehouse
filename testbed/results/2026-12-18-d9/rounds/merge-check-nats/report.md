# Results: merge-check-nats

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-merge-check-nats | 216 | 11,310 | 27.56 | 10/10 | 32.0 ms | 38.0 ms | 29.7 ms | 61.1 ms | 91.6 ms | 33.8 ms | 35.9 ms | 46.9 ms | 127.1 ms | 65.5 ms | 347 |

- lakectl-merge-check-nats: realtime-only checks 10/10
