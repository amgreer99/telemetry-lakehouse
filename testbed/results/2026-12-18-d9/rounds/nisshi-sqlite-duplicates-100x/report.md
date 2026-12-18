# Results: nisshi-sqlite-duplicates-100x

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: duplicates-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-nisshi-sqlite-duplicates-100x | 216 | 11,752 | 23.14 | 2/10 | ✗ | ✗ | ✗ | 110.4 ms | ✗ | 52.6 ms | ✗ | ✗ | ✗ | ✗ | 336 |

- lakectl-nisshi-sqlite-duplicates-100x Q01: row count 5,514 != expected 5,400
- lakectl-nisshi-sqlite-duplicates-100x Q02: row count 18,345 != expected 18,000
- lakectl-nisshi-sqlite-duplicates-100x Q03: column n: sorted row 0: 61 != expected 60
- lakectl-nisshi-sqlite-duplicates-100x Q05: column n_warn: sorted row 0: 12487 != expected 12228
- lakectl-nisshi-sqlite-duplicates-100x Q07: column n_samples: sorted row 0: 75 != expected 73
- lakectl-nisshi-sqlite-duplicates-100x Q08: column n_lock: sorted row 0: 524 != expected 514
- lakectl-nisshi-sqlite-duplicates-100x Q09: column n: sorted row 0: 22051 != expected 21600
- lakectl-nisshi-sqlite-duplicates-100x Q10: column n: sorted row 0: 3782 != expected 3600
- lakectl-nisshi-sqlite-duplicates-100x: realtime-only checks 2/10
