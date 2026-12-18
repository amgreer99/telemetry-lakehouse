# Results: d7

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## week seed 0: history

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| datafusion-ducklake | 236.4 ms |  |  | 40/40 | 42.3 ms | 56.4 ms | 73.5 ms | 1.62 | 2.49 | 165.0 ms | 371.5 ms | 144.2 ms | 1.31 | 118.8 ms | 136 |
| duckdb-ducklake | 556.2 ms |  |  | 40/40 | 22.1 ms | 24.1 ms | 30.3 ms | 475.7 ms | 1.16 | 85.3 ms | 56.1 ms | 119.0 ms | 1.68 | 79.5 ms | 521 |
| duckdb-iceberg | 646.0 ms |  |  | 40/40 | 22.8 ms | 24.4 ms | 38.6 ms | 462.4 ms | 1.19 | 95.6 ms | 66.5 ms | 123.1 ms | 1.70 | 111.7 ms | 557 |
| duckdb-keys | 507.1 ms |  |  | 40/40 | 12.8 ms | 22.2 ms | 55.3 ms | 505.5 ms | 1.14 | 111.5 ms | 78.8 ms | 154.5 ms | 1.72 | 108.4 ms | 523 |
| duckdb-parquet | 15.6 ms |  |  | 40/40 | 27.8 ms | 33.4 ms | 56.6 ms | 1.01 | 1.39 | 100.0 ms | 64.4 ms | 143.5 ms | 1.21 | 120.5 ms | 360 |
| pyiceberg-duckdb | 88.2 ms |  |  | 40/40 | 74.0 ms | 76.4 ms | 129.2 ms | 534.8 ms | 1.25 | 183.1 ms | 160.4 ms | 220.5 ms | 1.74 | 201.4 ms | 526 |
| trino-iceberg | 551.6 ms |  |  | 40/40 | 286.7 ms | 288.1 ms | 343.1 ms | 3.22 | 4.87 | 459.2 ms | 406.8 ms | 739.0 ms | 1.86 | 363.6 ms | 213 |

