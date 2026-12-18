# Results: kafka-restart

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-kafka-restart | 216 | 11,548 | 22.55 | 10/10 | 28.6 ms | 41.4 ms | 35.2 ms | 62.5 ms | 106.5 ms | 28.3 ms | 31.7 ms | 53.9 ms | 148.2 ms | 47.5 ms | 353 |

- lakectl-kafka-restart: realtime-only checks 10/10
