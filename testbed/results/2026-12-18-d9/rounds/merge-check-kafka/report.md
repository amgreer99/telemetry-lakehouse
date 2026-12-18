# Results: merge-check-kafka

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-merge-check-kafka | 216 | 11,475 | 24.08 | 10/10 | 35.4 ms | 44.5 ms | 32.5 ms | 54.4 ms | 102.0 ms | 36.5 ms | 31.8 ms | 49.7 ms | 139.5 ms | 38.5 ms | 355 |

- lakectl-merge-check-kafka: realtime-only checks 10/10
