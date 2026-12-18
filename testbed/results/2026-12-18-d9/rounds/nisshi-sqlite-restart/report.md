# Results: nisshi-sqlite-restart

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-nisshi-sqlite-restart | 216 | 11,509 | 23.36 | 10/10 | 35.8 ms | 33.8 ms | 32.2 ms | 59.0 ms | 106.4 ms | 28.9 ms | 33.6 ms | 46.6 ms | 100.2 ms | 44.6 ms | 352 |

- lakectl-nisshi-sqlite-restart: realtime-only checks 10/10
