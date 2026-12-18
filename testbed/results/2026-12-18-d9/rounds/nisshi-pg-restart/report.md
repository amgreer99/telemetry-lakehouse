# Results: nisshi-pg-restart

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-nisshi-pg-restart | 216 | 11,480 | 23.96 | 10/10 | 29.7 ms | 35.1 ms | 30.0 ms | 66.1 ms | 112.7 ms | 38.4 ms | 44.0 ms | 61.5 ms | 156.6 ms | 58.3 ms | 350 |

- lakectl-nisshi-pg-restart: realtime-only checks 10/10
