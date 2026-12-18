# Results: smoke-nats

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-smoke-nats | 216 | 11,312 | 27.54 | 10/10 | 20.5 ms | 23.9 ms | 23.4 ms | 41.6 ms | 67.9 ms | 25.4 ms | 25.9 ms | 35.5 ms | 83.6 ms | 39.0 ms | 358 |

- lakectl-smoke-nats: realtime-only checks 10/10
