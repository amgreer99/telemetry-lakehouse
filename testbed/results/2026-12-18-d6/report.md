# Results: d6

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: kafka-clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-60s-otel-off | 216 | 11,389 | 25.89 | 10/10 | 15.7 ms | 25.8 ms | 18.5 ms | 29.0 ms | 49.1 ms | 20.2 ms | 20.8 ms | 30.0 ms | 56.3 ms | 27.7 ms | 358 |
| lakectl-60s-otel-on | 216 | 11,388 | 25.92 | 10/10 | 15.4 ms | 17.6 ms | 15.1 ms | 28.3 ms | 47.1 ms | 19.9 ms | 18.4 ms | 26.4 ms | 55.3 ms | 25.1 ms | 364 |

- lakectl-60s-otel-off: realtime-only checks 10/10
- lakectl-60s-otel-on: realtime-only checks 10/10

## tiny seed 0: kafka-replay-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-60s-otel-on | 216 | 10,414 | 26.36 | 20/20 | 17.3 ms | 20.3 ms | 16.7 ms | 32.7 ms | 51.0 ms | 21.1 ms | 20.8 ms | 32.0 ms | 61.0 ms | 24.4 ms | 739 |

- lakectl-60s-otel-on: realtime-only checks 10/10
