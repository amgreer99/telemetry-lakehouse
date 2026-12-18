# Results: nisshi-sqlite-clean-100x

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-nisshi-sqlite-clean-100x | 216 | 11,476 | 24.04 | 10/10 | 28.8 ms | 37.1 ms | 26.7 ms | 65.0 ms | 109.2 ms | 35.6 ms | 33.1 ms | 49.0 ms | 122.6 ms | 49.4 ms | 352 |

- lakectl-nisshi-sqlite-clean-100x: realtime-only checks 10/10
