# Results: iggy-restart

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-iggy-restart | 216 | 11,588 | 21.72 | 10/10 | 28.6 ms | 36.4 ms | 30.5 ms | 61.4 ms | 127.7 ms | 45.5 ms | 52.0 ms | 57.9 ms | 161.4 ms | 71.2 ms | 352 |

- lakectl-iggy-restart: realtime-only checks 10/10
