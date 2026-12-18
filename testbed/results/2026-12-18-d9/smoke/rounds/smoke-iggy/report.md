# Results: smoke-iggy

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-smoke-iggy | 216 | 11,603 | 21.43 | 10/10 | 23.4 ms | 26.8 ms | 21.7 ms | 40.4 ms | 80.5 ms | 31.5 ms | 29.1 ms | 36.3 ms | 86.6 ms | 34.8 ms | 362 |

- lakectl-smoke-iggy: realtime-only checks 10/10
