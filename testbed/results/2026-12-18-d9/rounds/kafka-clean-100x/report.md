# Results: kafka-clean-100x

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-kafka-clean-100x | 216 | 11,546 | 22.60 | 10/10 | 23.2 ms | 23.3 ms | 24.5 ms | 52.7 ms | 106.6 ms | 30.5 ms | 29.8 ms | 39.6 ms | 100.7 ms | 40.7 ms | 357 |

- lakectl-kafka-clean-100x: realtime-only checks 10/10
