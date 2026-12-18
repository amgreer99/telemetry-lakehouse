# Results: nats-duplicates-100x-msgid

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: duplicates-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-nats-duplicates-100x-msgid | 216 | 11,484 | 28.71 | 2/10 | ✗ | ✗ | ✗ | 107.9 ms | ✗ | 46.9 ms | ✗ | ✗ | ✗ | ✗ | 327 |

- lakectl-nats-duplicates-100x-msgid Q01: row count 5,459 != expected 5,400
- lakectl-nats-duplicates-100x-msgid Q02: row count 18,167 != expected 18,000
- lakectl-nats-duplicates-100x-msgid Q03: column n: sorted row 2: 61 != expected 60
- lakectl-nats-duplicates-100x-msgid Q05: column n_warn: sorted row 0: 12350 != expected 12228
- lakectl-nats-duplicates-100x-msgid Q07: column n_samples: sorted row 1: 206 != expected 205
- lakectl-nats-duplicates-100x-msgid Q08: column n_lock: sorted row 0: 519 != expected 514
- lakectl-nats-duplicates-100x-msgid Q09: column n: sorted row 0: 21825 != expected 21600
- lakectl-nats-duplicates-100x-msgid Q10: column n: sorted row 0: 3696 != expected 3600
- lakectl-nats-duplicates-100x-msgid: realtime-only checks 2/10
