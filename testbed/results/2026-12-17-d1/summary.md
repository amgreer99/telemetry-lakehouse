## Backlog drain

| Run | Rows | Drain s | Rows/s | CPU µs/row | Server CPU s | Bridge CPU s | Peak MB | Commits | Conflicts | Commit s p50 / max |
|---|---|---|---|---|---|---|---|---|---|---|
| lakectl-w1 | 11,016,000 | 20.4 | 539,895 | 1.54 |  |  | 855 |  |  |  |
| lakectl-w2 | 11,016,000 | 16.4 | 672,960 | 1.70 |  |  | 1,768 |  |  |  |
| lakectl-w4 | 11,016,000 | 15.1 | 730,395 | 1.97 |  |  | 2,528 |  |  |  |
| arc-msgpack-w1 | 11,016,000 | 19.8 | 556,109 | 1.70 | 6.0 | 12.8 | 152 |  |  |  |
| arc-lp-w1 | 11,016,000 | 56.9 | 193,554 | 5.93 | 39.3 | 26.1 | 186 |  |  |  |
| iceberg-connect-w1 | 11,016,000 | 72.0 | 152,989 | 9.84 | 65.9 | 42.5 | 985 |  |  |  |
| lakectl-week-w1 | 77,112,000 | 94.1 | 819,814 | 1.50 |  |  | 1,038 | 39 | 0 | 0.063 / 0.093 |
| lakectl-commits-w1 | 2,754,000 | 10.7 | 258,335 | 2.77 |  |  | 254 | 37 | 0 | 0.046 / 0.060 |
| lakectl-commits-w2 | 2,754,000 | 9.6 | 285,574 | 3.76 |  |  | 447 | 38 | 8 | 0.053 / 0.129 |
| lakectl-commits-w4 | 2,754,000 | 9.9 | 279,160 | 4.71 |  |  | 789 | 38 | 10 | 0.049 / 0.068 |
| lakectl-week-w2 | 77,112,000 | 65.0 | 1,186,130 | 1.66 |  |  | 1,833 | 39 | 1 | 0.079 / 0.136 |
| lakectl-week-w4 | 77,112,000 | 45.3 | 1,702,666 | 1.43 |  |  | 3,510 | 40 | 1 | 0.082 / 0.250 |
| lakectl-storm-w1 | 2,754,000 | 100.9 | 27,286 | 32.01 |  |  | 297 | 1188 | 0 | 0.059 / 0.080 |
| lakectl-storm-append-w1 | 2,754,000 | 86.7 | 31,746 | 27.62 |  |  | 252 | 1188 | 0 | 0.046 / 0.129 |
| lakectl-storm-append-w2 | 2,754,000 | 90.3 | 30,502 | 31.89 |  |  | 438 | 1404 | 0 | 0.042 / 8.940 |
| lakectl-storm-append-w4 | 2,754,000 | 95.3 | 28,910 | 39.83 |  |  | 664 | 1512 | 1 | 0.045 / 6.932 |
| lakectl-storm-append-w8 | 2,754,000 | 80.6 | 34,154 | 37.91 |  |  | 1,321 | 1260 | 2 | 0.048 / 6.770 |

## Paced runs (tiny tier, 100x)

| Stack | Scenario | Ingest rows/s | Lag p50 / max s | Realtime checks | Clean-key checks (2 runs) | Files | Snapshots (lakectl, Iceberg) or HTTP posts (Arc) | Peak RSS MB | CPU s |
|---|---|---|---|---|---|---|---|---|---|
| arc-lp | kafka-clean-100x | 12,430 | 2 / 4 | 10/10 | 10/10 | 56 | 401 | 365 | 40.4 |
| arc-msgpack | kafka-clean-100x | 12,628 | 2 / 4 | 10/10 | 10/10 | 59 | 420 | 331 | 37.4 |
| iceberg-connect-300s | kafka-clean-100x | 8,592 |  /  | 10/10 | 10/10 | 1 | 1 | 1,055 | 47.1 |
| iceberg-connect-60s | kafka-clean-100x | 10,575 | 25 / 60 | 10/10 | 10/10 | 4 | 4 | 975 | 46.9 |
| lakectl-10s | kafka-clean-100x | 12,274 | 5 / 10 | 10/10 | 10/10 | 22 | 50 | 330 | 35.8 |
| lakectl-300s | kafka-clean-100x | 5,988 | 30 / 58 | 10/10 | 10/10 | 2 | 30 | 320 | 45.8 |
| lakectl-60s | kafka-clean-100x | 11,354 | 26 / 61 | 10/10 | 10/10 | 4 | 32 | 324 | 39.9 |
| arc-lp | kafka-duplicates-100x | 12,796 | 2 / 4 | 2/10 | 2/10 | 56 | 395 | 381 | 47.5 |
| arc-msgpack | kafka-duplicates-100x | 12,783 | 2 / 4 | 2/10 | 2/10 | 59 | 420 | 345 | 44.2 |
| iceberg-connect-60s | kafka-duplicates-100x | 10,797 | 25 / 61 | 2/10 | 2/10 | 4 | 4 | 1,022 | 50.6 |
| lakectl-60s | kafka-duplicates-100x | 11,567 | 27 / 61 | 2/10 | 2/10 | 4 | 32 | 328 | 42.0 |
| arc-lp | kafka-late-100x | 12,482 | 2 / 15 | 10/10 | 10/10 | 58 | 372 | 383 | 41.0 |
| arc-msgpack | kafka-late-100x | 12,565 | 2 / 15 | 10/10 | 10/10 | 60 | 391 | 341 | 39.8 |
| iceberg-connect-60s | kafka-late-100x | 10,579 | 24 / 60 | 10/10 | 10/10 | 4 | 4 | 1,049 | 48.6 |
| lakectl-60s | kafka-late-100x | 11,336 | 27 / 62 | 10/10 | 10/10 | 4 | 32 | 328 | 39.4 |
| arc-lp | kafka-messy-100x | 11,703 | 2 / 14 | 2/10 | 20/20 | 168 | 375 | 454 | 47.5 |
| arc-msgpack | kafka-messy-100x | 11,758 | 2 / 14 | 2/10 | 20/20 | 168 | 394 | 426 | 44.5 |
| iceberg-connect-60s | kafka-messy-100x | 9,891 | 25 / 59 | 2/10 | 20/20 | 1 | 6 | 1,051 | 54.3 |
| lakectl-60s | kafka-messy-100x | 10,609 | 26 / 60 | 2/10 | 20/20 | 0 | 34 | 799 | 48.5 |

### Failing realtime checks

- arc-lp / kafka-duplicates-100x / Q01: row count 5,514 != expected 5,400
- arc-lp / kafka-duplicates-100x / Q02: row count 18,345 != expected 18,000
- arc-lp / kafka-duplicates-100x / Q03: column n: sorted row 0: 61 != expected 60
- arc-lp / kafka-duplicates-100x / Q05: column n_warn: sorted row 0: 12487 != expected 12228
- arc-lp / kafka-duplicates-100x / Q07: column n_samples: sorted row 0: 75 != expected 73
- arc-lp / kafka-duplicates-100x / Q08: column n_lock: sorted row 0: 524 != expected 514
- arc-lp / kafka-duplicates-100x / Q09: column n: sorted row 0: 22051 != expected 21600
- arc-lp / kafka-duplicates-100x / Q10: column n: sorted row 0: 3782 != expected 3600
- arc-msgpack / kafka-duplicates-100x / Q01: row count 5,514 != expected 5,400
- arc-msgpack / kafka-duplicates-100x / Q02: row count 18,345 != expected 18,000
- arc-msgpack / kafka-duplicates-100x / Q03: column n: sorted row 0: 61 != expected 60
- arc-msgpack / kafka-duplicates-100x / Q05: column n_warn: sorted row 0: 12487 != expected 12228
- arc-msgpack / kafka-duplicates-100x / Q07: column n_samples: sorted row 0: 75 != expected 73
- arc-msgpack / kafka-duplicates-100x / Q08: column n_lock: sorted row 0: 524 != expected 514
- arc-msgpack / kafka-duplicates-100x / Q09: column n: sorted row 0: 22051 != expected 21600
- arc-msgpack / kafka-duplicates-100x / Q10: column n: sorted row 0: 3782 != expected 3600
- iceberg-connect-60s / kafka-duplicates-100x / Q01: row count 5,514 != expected 5,400
- iceberg-connect-60s / kafka-duplicates-100x / Q02: row count 18,345 != expected 18,000
- iceberg-connect-60s / kafka-duplicates-100x / Q03: column n: sorted row 0: 61 != expected 60
- iceberg-connect-60s / kafka-duplicates-100x / Q05: column n_warn: sorted row 0: 12487 != expected 12228
- iceberg-connect-60s / kafka-duplicates-100x / Q07: column n_samples: sorted row 0: 75 != expected 73
- iceberg-connect-60s / kafka-duplicates-100x / Q08: column n_lock: sorted row 0: 524 != expected 514
- iceberg-connect-60s / kafka-duplicates-100x / Q09: column n: sorted row 0: 22051 != expected 21600
- iceberg-connect-60s / kafka-duplicates-100x / Q10: column n: sorted row 0: 3782 != expected 3600
- lakectl-60s / kafka-duplicates-100x / Q01: row count 5,514 != expected 5,400
- lakectl-60s / kafka-duplicates-100x / Q02: row count 18,345 != expected 18,000
- lakectl-60s / kafka-duplicates-100x / Q03: column n: sorted row 0: 61 != expected 60
- lakectl-60s / kafka-duplicates-100x / Q05: column n_warn: sorted row 0: 12487 != expected 12228
- lakectl-60s / kafka-duplicates-100x / Q07: column n_samples: sorted row 0: 75 != expected 73
- lakectl-60s / kafka-duplicates-100x / Q08: column n_lock: sorted row 0: 524 != expected 514
- lakectl-60s / kafka-duplicates-100x / Q09: column n: sorted row 0: 22051 != expected 21600
- lakectl-60s / kafka-duplicates-100x / Q10: column n: sorted row 0: 3782 != expected 3600
- arc-lp / kafka-messy-100x / Q01: row count 4,927 != expected 4,825
- arc-lp / kafka-messy-100x / Q02: row count 18,345 != expected 18,000
- arc-lp / kafka-messy-100x / Q03: column n: sorted row 0: 61 != expected 60
- arc-lp / kafka-messy-100x / Q05: column n_warn: sorted row 0: 12046 != expected 11796
- arc-lp / kafka-messy-100x / Q07: column n_samples: sorted row 0: 75 != expected 73
- arc-lp / kafka-messy-100x / Q08: column n_lock: sorted row 0: 524 != expected 514
- arc-lp / kafka-messy-100x / Q09: column n: sorted row 0: 20197 != expected 19789
- arc-lp / kafka-messy-100x / Q10: column n: sorted row 0: 2686 != expected 2555
- arc-msgpack / kafka-messy-100x / Q01: row count 4,927 != expected 4,825
- arc-msgpack / kafka-messy-100x / Q02: row count 18,345 != expected 18,000
- arc-msgpack / kafka-messy-100x / Q03: column n: sorted row 0: 61 != expected 60
- arc-msgpack / kafka-messy-100x / Q05: column n_warn: sorted row 0: 12046 != expected 11796
- arc-msgpack / kafka-messy-100x / Q07: column n_samples: sorted row 0: 75 != expected 73
- arc-msgpack / kafka-messy-100x / Q08: column n_lock: sorted row 0: 524 != expected 514
- arc-msgpack / kafka-messy-100x / Q09: column n: sorted row 0: 20197 != expected 19789
- arc-msgpack / kafka-messy-100x / Q10: column n: sorted row 0: 2686 != expected 2555
- iceberg-connect-60s / kafka-messy-100x / Q01: row count 4,927 != expected 4,825
- iceberg-connect-60s / kafka-messy-100x / Q02: row count 18,345 != expected 18,000
- iceberg-connect-60s / kafka-messy-100x / Q03: column n: sorted row 0: 61 != expected 60
- iceberg-connect-60s / kafka-messy-100x / Q05: column n_warn: sorted row 0: 12046 != expected 11796
- iceberg-connect-60s / kafka-messy-100x / Q07: column n_samples: sorted row 0: 75 != expected 73
- iceberg-connect-60s / kafka-messy-100x / Q08: column n_lock: sorted row 0: 524 != expected 514
- iceberg-connect-60s / kafka-messy-100x / Q09: column n: sorted row 0: 20197 != expected 19789
- iceberg-connect-60s / kafka-messy-100x / Q10: column n: sorted row 0: 2686 != expected 2555
- lakectl-60s / kafka-messy-100x / Q01: row count 4,927 != expected 4,825
- lakectl-60s / kafka-messy-100x / Q02: row count 18,345 != expected 18,000
- lakectl-60s / kafka-messy-100x / Q03: column n: sorted row 0: 61 != expected 60
- lakectl-60s / kafka-messy-100x / Q05: column n_warn: sorted row 0: 12046 != expected 11796
- lakectl-60s / kafka-messy-100x / Q07: column n_samples: sorted row 0: 75 != expected 73
- lakectl-60s / kafka-messy-100x / Q08: column n_lock: sorted row 0: 524 != expected 514
- lakectl-60s / kafka-messy-100x / Q09: column n: sorted row 0: 20197 != expected 19789
- lakectl-60s / kafka-messy-100x / Q10: column n: sorted row 0: 2686 != expected 2555
