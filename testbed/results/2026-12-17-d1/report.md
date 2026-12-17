# Results: d1

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## tiny seed 0: kafka-clean-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| arc-lp | 216 | 12,430 | 5.65 | 10/10 | 26.5 ms | 24.6 ms | 53.0 ms | 59.4 ms | 105.8 ms | 51.4 ms | 53.7 ms | 216.2 ms | 151.8 ms | 177.8 ms | 157 |
| arc-msgpack | 216 | 12,628 | 2.17 | 10/10 | 23.1 ms | 25.9 ms | 36.7 ms | 60.3 ms | 103.6 ms | 36.7 ms | 38.6 ms | 146.4 ms | 114.5 ms | 126.9 ms | 157 |
| iceberg-connect-300s | 216 | 8,592 | 105 | 10/10 | 71.4 ms | 69.2 ms | 91.9 ms | 137.5 ms | 237.9 ms | 75.7 ms | 78.3 ms | 77.0 ms | 184.2 ms | 143.6 ms | 317 |
| iceberg-connect-60s | 216 | 10,575 | 44.50 | 10/10 | 38.8 ms | 40.9 ms | 42.2 ms | 61.4 ms | 99.7 ms | 41.9 ms | 41.7 ms | 40.1 ms | 69.7 ms | 65.6 ms | 323 |
| lakectl-10s | 216 | 12,274 | 8.46 | 10/10 | 19.5 ms | 25.9 ms | 28.2 ms | 41.0 ms | 64.8 ms | 30.9 ms | 29.1 ms | 36.1 ms | 72.8 ms | 44.8 ms | 330 |
| lakectl-300s | 216 | 5,988 | 244 | 10/10 | 20.1 ms | 29.2 ms | 22.5 ms | 36.9 ms | 59.7 ms | 29.6 ms | 22.3 ms | 42.7 ms | 78.7 ms | 33.9 ms | 320 |
| lakectl-60s | 216 | 11,354 | 26.64 | 10/10 | 25.9 ms | 37.9 ms | 35.1 ms | 55.7 ms | 112.4 ms | 35.2 ms | 33.9 ms | 55.4 ms | 113.9 ms | 48.0 ms | 324 |

- arc-lp: realtime-only checks 10/10
- arc-msgpack: realtime-only checks 10/10
- iceberg-connect-300s: realtime-only checks 10/10
- iceberg-connect-60s: realtime-only checks 10/10
- lakectl-10s: realtime-only checks 10/10
- lakectl-300s: realtime-only checks 10/10
- lakectl-60s: realtime-only checks 10/10

## tiny seed 0: kafka-duplicates-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| arc-lp | 216 | 12,796 | 3.66 | 2/10 | ✗ | ✗ | ✗ | 64.9 ms | ✗ | 50.6 ms | ✗ | ✗ | ✗ | ✗ | 161 |
| arc-msgpack | 216 | 12,783 | 3.88 | 2/10 | ✗ | ✗ | ✗ | 57.5 ms | ✗ | 40.8 ms | ✗ | ✗ | ✗ | ✗ | 156 |
| iceberg-connect-60s | 216 | 10,797 | 44.30 | 2/10 | ✗ | ✗ | ✗ | 67.5 ms | ✗ | 40.7 ms | ✗ | ✗ | ✗ | ✗ | 312 |
| lakectl-60s | 216 | 11,567 | 26.98 | 2/10 | ✗ | ✗ | ✗ | 38.8 ms | ✗ | 27.0 ms | ✗ | ✗ | ✗ | ✗ | 328 |

- arc-lp Q01: row count 5,514 != expected 5,400
- arc-lp Q02: row count 18,345 != expected 18,000
- arc-lp Q03: column n: sorted row 0: 61 != expected 60
- arc-lp Q05: column n_warn: sorted row 0: 12487 != expected 12228
- arc-lp Q07: column n_samples: sorted row 0: 75 != expected 73
- arc-lp Q08: column n_lock: sorted row 0: 524 != expected 514
- arc-lp Q09: column n: sorted row 0: 22051 != expected 21600
- arc-lp Q10: column n: sorted row 0: 3782 != expected 3600
- arc-lp: realtime-only checks 2/10
- arc-msgpack Q01: row count 5,514 != expected 5,400
- arc-msgpack Q02: row count 18,345 != expected 18,000
- arc-msgpack Q03: column n: sorted row 0: 61 != expected 60
- arc-msgpack Q05: column n_warn: sorted row 0: 12487 != expected 12228
- arc-msgpack Q07: column n_samples: sorted row 0: 75 != expected 73
- arc-msgpack Q08: column n_lock: sorted row 0: 524 != expected 514
- arc-msgpack Q09: column n: sorted row 0: 22051 != expected 21600
- arc-msgpack Q10: column n: sorted row 0: 3782 != expected 3600
- arc-msgpack: realtime-only checks 2/10
- iceberg-connect-60s Q01: row count 5,514 != expected 5,400
- iceberg-connect-60s Q02: row count 18,345 != expected 18,000
- iceberg-connect-60s Q03: column n: sorted row 0: 61 != expected 60
- iceberg-connect-60s Q05: column n_warn: sorted row 0: 12487 != expected 12228
- iceberg-connect-60s Q07: column n_samples: sorted row 0: 75 != expected 73
- iceberg-connect-60s Q08: column n_lock: sorted row 0: 524 != expected 514
- iceberg-connect-60s Q09: column n: sorted row 0: 22051 != expected 21600
- iceberg-connect-60s Q10: column n: sorted row 0: 3782 != expected 3600
- iceberg-connect-60s: realtime-only checks 2/10
- lakectl-60s Q01: row count 5,514 != expected 5,400
- lakectl-60s Q02: row count 18,345 != expected 18,000
- lakectl-60s Q03: column n: sorted row 0: 61 != expected 60
- lakectl-60s Q05: column n_warn: sorted row 0: 12487 != expected 12228
- lakectl-60s Q07: column n_samples: sorted row 0: 75 != expected 73
- lakectl-60s Q08: column n_lock: sorted row 0: 524 != expected 514
- lakectl-60s Q09: column n: sorted row 0: 22051 != expected 21600
- lakectl-60s Q10: column n: sorted row 0: 3782 != expected 3600
- lakectl-60s: realtime-only checks 2/10

## tiny seed 0: kafka-late-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| arc-lp | 216 | 12,482 | 4.72 | 10/10 | 31.5 ms | 24.2 ms | 44.2 ms | 61.2 ms | 122.4 ms | 44.0 ms | 48.4 ms | 150.3 ms | 126.1 ms | 142.8 ms | 183 |
| arc-msgpack | 216 | 12,565 | 3.25 | 10/10 | 26.1 ms | 26.8 ms | 39.3 ms | 54.3 ms | 107.7 ms | 38.2 ms | 32.5 ms | 132.9 ms | 115.8 ms | 135.4 ms | 174 |
| iceberg-connect-60s | 216 | 10,579 | 44.40 | 10/10 | 46.3 ms | 49.6 ms | 47.9 ms | 71.4 ms | 97.1 ms | 49.2 ms | 46.6 ms | 47.5 ms | 78.1 ms | 75.5 ms | 341 |
| lakectl-60s | 216 | 11,336 | 27.02 | 10/10 | 21.9 ms | 27.4 ms | 27.7 ms | 46.2 ms | 73.7 ms | 28.9 ms | 26.8 ms | 44.6 ms | 83.8 ms | 44.8 ms | 328 |

- arc-lp: realtime-only checks 10/10
- arc-msgpack: realtime-only checks 10/10
- iceberg-connect-60s: realtime-only checks 10/10
- lakectl-60s: realtime-only checks 10/10

## tiny seed 0: kafka-messy-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| arc-lp | 216 | 11,703 | 4.06 | 20/20 | 37.3 ms | 32.8 ms | 54.3 ms | 69.3 ms | 108.0 ms | 51.7 ms | 50.1 ms | 154.6 ms | 125.7 ms | 149.7 ms | 454 |
| arc-msgpack | 216 | 11,758 | 3.02 | 20/20 | 23.7 ms | 34.1 ms | 29.3 ms | 74.4 ms | 118.7 ms | 28.2 ms | 31.1 ms | 135.4 ms | 137.0 ms | 140.8 ms | 426 |
| iceberg-connect-60s | 216 | 9,891 | 44.35 | 20/20 | 23.5 ms | 29.5 ms | 30.0 ms | 52.7 ms | 92.5 ms | 33.0 ms | 31.9 ms | 42.3 ms | 77.3 ms | 40.9 ms | 828 |
| lakectl-60s | 216 | 10,609 | 26.73 | 20/20 | 26.2 ms | 26.7 ms | 26.3 ms | 39.7 ms | 65.2 ms | 25.9 ms | 30.1 ms | 39.5 ms | 77.7 ms | 36.8 ms | 799 |

- arc-lp: realtime-only checks 2/10
- arc-msgpack: realtime-only checks 2/10
- iceberg-connect-60s: realtime-only checks 2/10
- lakectl-60s: realtime-only checks 2/10
