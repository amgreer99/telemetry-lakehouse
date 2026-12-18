# Results: nisshi-pg-clean-100x

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-nisshi-pg-clean-100x | 216 | 11,496 | 23.63 | 10/10 | 23.4 ms | 32.8 ms | 32.0 ms | 56.6 ms | 99.2 ms | 32.6 ms | 38.7 ms | 61.3 ms | 143.4 ms | 37.2 ms | 350 |

- lakectl-nisshi-pg-clean-100x: realtime-only checks 10/10
