# Results: nats-restart

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-nats-restart | 216 | 11,313 | 27.50 | 10/10 | 27.0 ms | 34.1 ms | 25.7 ms | 47.1 ms | 79.2 ms | 33.5 ms | 29.8 ms | 43.1 ms | 94.6 ms | 40.8 ms | 350 |

- lakectl-nats-restart: realtime-only checks 10/10
