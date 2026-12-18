# Results: smoke-nisshi-pg

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-smoke-nisshi-pg | 216 | 11,529 | 22.94 | 10/10 | 25.8 ms | 27.1 ms | 28.7 ms | 38.9 ms | 78.9 ms | 25.5 ms | 29.3 ms | 39.6 ms | 99.9 ms | 37.5 ms | 361 |

- lakectl-smoke-nisshi-pg: realtime-only checks 10/10
