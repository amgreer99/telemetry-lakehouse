# Results: d0

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## day seed 0: history

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| duckdb-parquet | 5.7 ms |  |  | 40/40 | 14.3 ms | 17.9 ms | 24.6 ms | 145.1 ms | 182.5 ms | 41.0 ms | 26.0 ms | 42.0 ms | 160.6 ms | 45.3 ms | 229 |
| lakehouse-catalog | 4.67 |  |  | 40/40 | 22.3 ms | 22.7 ms | 24.5 ms | 81.9 ms | 164.7 ms | 42.8 ms | 31.0 ms | 49.2 ms | 221.7 ms | 40.2 ms | 2,043 |
| lakehouse-keys | 410.2 ms |  |  | 40/40 | 11.6 ms | 20.3 ms | 14.9 ms | 68.8 ms | 150.9 ms | 37.6 ms | 23.7 ms | 49.1 ms | 212.1 ms | 27.8 ms | 344 |


## dense-day seed 0: history

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| duckdb-parquet | 23.3 ms |  |  | 40/40 | 42.2 ms | 51.1 ms | 84.2 ms | 2.28 | 3.00 | 117.4 ms | 80.5 ms | 140.7 ms | 2.56 | 165.4 ms | 308 |
| lakehouse-catalog | 117 |  |  | 40/40 | 28.5 ms | 32.4 ms | 28.8 ms | 1.05 | 2.63 | 62.0 ms | 51.8 ms | 61.1 ms | 3.29 | 67.3 ms | 11,535 |
| lakehouse-keys | 504.8 ms |  |  | 40/40 | 22.7 ms | 48.3 ms | 38.8 ms | 1.13 | 2.49 | 75.6 ms | 46.8 ms | 96.5 ms | 3.39 | 103.8 ms | 627 |


## tiny seed 0: history

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| duckdb-parquet | 13.7 ms |  |  | 40/40 | 11.8 ms | 15.2 ms | 15.1 ms | 49.9 ms | 60.1 ms | 18.3 ms | 15.7 ms | 24.1 ms | 50.1 ms | 24.6 ms | 213 |
| lakehouse-catalog | 2.64 |  |  | 40/40 | 19.2 ms | 22.6 ms | 20.7 ms | 40.0 ms | 59.4 ms | 24.7 ms | 22.7 ms | 36.0 ms | 74.2 ms | 31.7 ms | 673 |
| lakehouse-keys | 431.1 ms |  |  | 40/40 | 11.4 ms | 20.1 ms | 13.1 ms | 31.2 ms | 50.8 ms | 18.4 ms | 16.0 ms | 32.1 ms | 64.3 ms | 21.0 ms | 312 |


## tiny seed 0: kafka-100x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 216 | 11,340 | 26.93 | 10/10 | 24.4 ms | 27.9 ms | 28.5 ms | 41.9 ms | 66.4 ms | 25.4 ms | 26.8 ms | 40.6 ms | 75.5 ms | 35.0 ms | 329 |

- lakehouse-catalog: realtime-only checks 10/10

## tiny seed 0: kafka-10x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 360 | 1,271 | 1.29 | - |  |  |  |  |  |  |  |  |  |  | 226 |


## tiny seed 0: kafka-1x

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 600 | 127 | 1.30 | - |  |  |  |  |  |  |  |  |  |  | 226 |


## tiny seed 0: kafka-asap

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 5.82 | 41,047 | 61.27 | 10/10 | 17.9 ms | 22.9 ms | 23.6 ms | 36.9 ms | 58.5 ms | 26.4 ms | 52.4 ms | 35.3 ms | 74.3 ms | 39.4 ms | 331 |

- lakehouse-catalog: realtime-only checks 10/10

## tiny seed 0: kafka-contacts

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 96.47 | 545 | 23.84 | 20/20 | 30.0 ms | 33.8 ms | 32.1 ms | 57.0 ms | 85.3 ms | 35.9 ms | 30.1 ms | 49.6 ms | 105.7 ms | 42.8 ms | 789 |

- lakehouse-catalog: realtime-only checks 10/10

## tiny seed 0: kafka-dup-reorder

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 216 | 11,525 | 27.86 | 2/10 | ✗ | ✗ | ✗ | 45.2 ms | ✗ | 26.1 ms | ✗ | ✗ | ✗ | ✗ | 330 |

- lakehouse-catalog Q01: row count 5,514 != expected 5,400
- lakehouse-catalog Q02: row count 18,345 != expected 18,000
- lakehouse-catalog Q03: column n: sorted row 0: 61 != expected 60
- lakehouse-catalog Q05: column n_warn: sorted row 0: 12487 != expected 12228
- lakehouse-catalog Q07: column n_samples: sorted row 0: 75 != expected 73
- lakehouse-catalog Q08: column n_lock: sorted row 0: 524 != expected 514
- lakehouse-catalog Q09: column n: sorted row 0: 22051 != expected 21600
- lakehouse-catalog Q10: column n: sorted row 0: 3782 != expected 3600
- lakehouse-catalog: realtime-only checks 2/10

## tiny seed 0: kafka-messy

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 216 | 10,566 | 27.71 | 20/20 | 20.6 ms | 28.0 ms | 26.7 ms | 40.6 ms | 67.4 ms | 30.3 ms | 23.2 ms | 33.9 ms | 75.5 ms | 35.3 ms | 805 |

- lakehouse-catalog: realtime-only checks 2/10

## tiny seed 0: kafka-replay

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| lakehouse-catalog | 216 | 10,380 | 27.15 | 20/20 | 21.7 ms | 23.1 ms | 21.5 ms | 40.2 ms | 63.9 ms | 26.2 ms | 25.4 ms | 40.9 ms | 79.5 ms | 30.5 ms | 779 |

- lakehouse-catalog: realtime-only checks 10/10

## week seed 0: history

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| duckdb-parquet | 11.6 ms |  |  | 40/40 | 28.3 ms | 39.6 ms | 48.4 ms | 804.4 ms | 1.16 | 82.5 ms | 54.9 ms | 127.1 ms | 1.01 | 125.2 ms | 350 |
| lakehouse-catalog | 27.83 |  |  | 40/40 | 21.7 ms | 34.4 ms | 35.1 ms | 399.3 ms | 982.9 ms | 87.2 ms | 54.0 ms | 111.5 ms | 1.33 | 83.7 ms | 2,358 |
| lakehouse-keys | 438.0 ms |  |  | 40/40 | 12.0 ms | 22.1 ms | 51.1 ms | 416.0 ms | 969.4 ms | 111.9 ms | 76.3 ms | 152.1 ms | 1.34 | 115.8 ms | 528 |

