# Results: nats-clean-100x

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-nats-clean-100x | 216 | 11,314 | 27.48 | 10/10 | 31.5 ms | 32.9 ms | 29.6 ms | 59.1 ms | 102.3 ms | 31.7 ms | 27.8 ms | 53.0 ms | 119.9 ms | 44.0 ms | 347 |

- lakectl-nats-clean-100x: realtime-only checks 10/10
