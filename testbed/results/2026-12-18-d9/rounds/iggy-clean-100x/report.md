# Results: iggy-clean-100x

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-iggy-clean-100x | 216 | 11,549 | 22.53 | 10/10 | 29.7 ms | 39.6 ms | 27.6 ms | 66.7 ms | 109.5 ms | 32.4 ms | 33.3 ms | 54.7 ms | 126.8 ms | 52.1 ms | 352 |

- lakectl-iggy-clean-100x: realtime-only checks 10/10
