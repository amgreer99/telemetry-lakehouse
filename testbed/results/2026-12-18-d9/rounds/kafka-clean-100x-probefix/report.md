# Results: kafka-clean-100x-probefix

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-kafka-clean-100x-probefix | 216 | 11,483 | 23.90 | 10/10 | 28.0 ms | 39.5 ms | 30.9 ms | 53.0 ms | 110.7 ms | 33.6 ms | 34.2 ms | 46.6 ms | 136.7 ms | 48.2 ms | 349 |

- lakectl-kafka-clean-100x-probefix: realtime-only checks 10/10
