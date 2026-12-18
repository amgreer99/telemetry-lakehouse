# Results: kafka-duplicates-100x-probefix

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: duplicates-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-kafka-duplicates-100x-probefix | 216 | 11,706 | 24.08 | 2/10 | ✗ | ✗ | ✗ | 109.8 ms | ✗ | 42.8 ms | ✗ | ✗ | ✗ | ✗ | 342 |

- lakectl-kafka-duplicates-100x-probefix Q01: row count 5,514 != expected 5,400
- lakectl-kafka-duplicates-100x-probefix Q02: row count 18,345 != expected 18,000
- lakectl-kafka-duplicates-100x-probefix Q03: column n: sorted row 0: 61 != expected 60
- lakectl-kafka-duplicates-100x-probefix Q05: column n_warn: sorted row 0: 12487 != expected 12228
- lakectl-kafka-duplicates-100x-probefix Q07: column n_samples: sorted row 0: 75 != expected 73
- lakectl-kafka-duplicates-100x-probefix Q08: column n_lock: sorted row 0: 524 != expected 514
- lakectl-kafka-duplicates-100x-probefix Q09: column n: sorted row 0: 22051 != expected 21600
- lakectl-kafka-duplicates-100x-probefix Q10: column n: sorted row 0: 3782 != expected 3600
- lakectl-kafka-duplicates-100x-probefix: realtime-only checks 2/10
