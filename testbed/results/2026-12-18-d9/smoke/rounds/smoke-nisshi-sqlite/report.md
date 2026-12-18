# Results: smoke-nisshi-sqlite

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-smoke-nisshi-sqlite | 216 | 11,539 | 22.76 | 10/10 | 24.4 ms | 33.3 ms | 23.5 ms | 43.2 ms | 76.1 ms | 26.6 ms | 24.4 ms | 45.9 ms | 124.9 ms | 42.0 ms | 363 |

- lakectl-smoke-nisshi-sqlite: realtime-only checks 10/10
