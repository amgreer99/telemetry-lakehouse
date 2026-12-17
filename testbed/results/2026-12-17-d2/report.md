# Results: d2

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## week seed 0: history

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| arc-flightsql-main | 289.6 ms |  |  | 40/40 | 1.42 | 1.37 | 1.35 | 3.66 | 4.93 | 1.31 | 1.33 | 7.02 | 5.94 | 7.06 | 188 |
| arc-http-arrow | 1.25 |  |  | 40/40 | 1.14 | 1.10 | 1.16 | 3.45 | 4.77 | 1.15 | 1.20 | 7.07 | 5.95 | 7.10 | 168 |
| arc-http-arrow-compacted | 16.2 ms |  |  | 40/40 | 44.3 ms | 27.9 ms | 465.7 ms | 2.14 | 3.82 | 415.3 ms | 399.5 ms | 5.61 | 4.34 | 5.35 | 173 |
| duckdb-parquet | 4.9 ms |  |  | 40/40 | 26.6 ms | 34.1 ms | 61.0 ms | 1.03 | 1.41 | 96.4 ms | 68.8 ms | 141.9 ms | 1.29 | 136.0 ms | 382 |
| flightsql-front-catalog | 206.4 ms |  |  | 40/40 | 59.4 ms | 132.1 ms | 77.4 ms | 2.65 | 1.19 | 95.0 ms | 72.1 ms | 129.6 ms | 1.73 | 115.8 ms | 184 |
| flightsql-front-catalog-naivets | 355.6 ms |  |  | 40/40 | 34.0 ms | 39.9 ms | 48.8 ms | 537.7 ms | 1.22 | 97.1 ms | 70.6 ms | 131.6 ms | 1.72 | 99.6 ms | 186 |
| flightsql-front-iceberg | 203.1 ms |  |  | 40/40 | 27.0 ms | 33.4 ms | 61.8 ms | 541.8 ms | 1.22 | 109.1 ms | 74.2 ms | 163.0 ms | 1.12 | 130.1 ms | 188 |
| flightsql-front-keys | 333.0 ms |  |  | 40/40 | 92.2 ms | 162.0 ms | 100.3 ms | 2.67 | 1.13 | 122.1 ms | 98.1 ms | 177.9 ms | 1.75 | 145.4 ms | 191 |
| flightsql-front-keys-naivets | 224.8 ms |  |  | 40/40 | 59.7 ms | 70.7 ms | 76.4 ms | 517.4 ms | 1.15 | 119.5 ms | 92.0 ms | 171.0 ms | 1.73 | 125.4 ms | 185 |
| flightsql-front-parquet | 355.7 ms |  |  | 40/40 | 35.3 ms | 43.8 ms | 62.3 ms | 1.03 | 1.40 | 107.2 ms | 69.8 ms | 144.2 ms | 1.25 | 129.7 ms | 187 |
| flightsql-gizmosql-parquet | 321.5 ms |  |  | 40/40 | 30.9 ms | 32.8 ms | 71.5 ms | 1.18 | 1.82 | 97.9 ms | 72.9 ms | 194.2 ms | 2.80 | 120.7 ms | 191 |
| greptimedb-pgwire | 368.1 ms |  |  | 40/40 | 116.6 ms | 63.8 ms | 2.06 | 2.91 | 3.67 | 2.07 | 2.45 | 5.54 | 2.79 | 3.83 | 170 |
| inproc-catalog | 566.2 ms |  |  | 40/40 | 20.0 ms | 27.1 ms | 41.5 ms | 494.8 ms | 1.17 | 84.0 ms | 56.4 ms | 120.5 ms | 1.73 | 79.9 ms | 558 |
| inproc-keys | 533.3 ms |  |  | 40/40 | 12.5 ms | 22.1 ms | 54.4 ms | 499.4 ms | 1.16 | 116.2 ms | 79.7 ms | 168.2 ms | 1.73 | 115.2 ms | 554 |
| quack-catalog | 236.0 ms |  |  | 40/40 | 84.9 ms | 256.3 ms | 107.1 ms | 5.22 | 2.32 | 165.1 ms | 112.3 ms | 235.8 ms | 3.39 | 201.0 ms | 238 |
| quack-catalog-naivets | 234.3 ms |  |  | 40/40 | 44.2 ms | 52.5 ms | 66.2 ms | 987.7 ms | 2.44 | 171.1 ms | 122.9 ms | 241.2 ms | 3.43 | 162.8 ms | 245 |
| quack-parquet | 229.5 ms |  |  | 40/40 | 56.7 ms | 70.6 ms | 118.6 ms | 2.04 | 2.74 | 180.2 ms | 123.6 ms | 288.3 ms | 2.47 | 227.7 ms | 241 |


## week seed 0: history-link

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| arc-flightsql-main | 213.0 ms |  |  | 40/40 | 1.43 | 1.41 | 1.40 | 3.70 | 5.21 | 1.54 | 1.52 | 7.32 | 6.09 | 7.28 | 188 |
| arc-http-arrow | 1.30 |  |  | 40/40 | 1.15 | 1.18 | 1.23 | 3.47 | 4.85 | 1.16 | 1.14 | 6.89 | 5.79 | 6.99 | 169 |
| arc-http-arrow-compacted | 24.5 ms |  |  | 40/40 | 92.6 ms | 81.2 ms | 539.8 ms | 2.08 | 3.69 | 422.8 ms | 407.0 ms | 5.42 | 4.36 | 5.20 | 173 |
| flightsql-front-catalog | 355.4 ms |  |  | 40/40 | 105.4 ms | 200.8 ms | 122.7 ms | 2.70 | 1.20 | 113.0 ms | 79.0 ms | 140.7 ms | 1.73 | 129.2 ms | 185 |
| flightsql-front-catalog-naivets | 350.2 ms |  |  | 40/40 | 73.6 ms | 101.3 ms | 95.1 ms | 522.6 ms | 1.18 | 107.9 ms | 82.7 ms | 132.6 ms | 1.70 | 95.0 ms | 184 |
| flightsql-front-iceberg | 219.1 ms |  |  | 40/40 | 77.9 ms | 102.2 ms | 130.1 ms | 579.4 ms | 1.29 | 125.9 ms | 88.8 ms | 190.3 ms | 1.16 | 147.1 ms | 187 |
| flightsql-front-keys | 364.1 ms |  |  | 40/40 | 128.0 ms | 232.3 ms | 150.4 ms | 2.67 | 1.19 | 142.0 ms | 108.5 ms | 202.4 ms | 1.77 | 155.2 ms | 182 |
| flightsql-front-keys-naivets | 209.2 ms |  |  | 40/40 | 106.3 ms | 128.5 ms | 123.4 ms | 522.0 ms | 1.16 | 128.2 ms | 99.6 ms | 184.5 ms | 1.73 | 131.0 ms | 187 |
| flightsql-front-parquet | 230.6 ms |  |  | 40/40 | 85.8 ms | 109.0 ms | 120.4 ms | 1.04 | 1.38 | 111.7 ms | 78.6 ms | 158.0 ms | 1.25 | 143.6 ms | 185 |
| flightsql-gizmosql-parquet | 340.1 ms |  |  | 40/40 | 77.0 ms | 99.2 ms | 123.3 ms | 1.21 | 1.84 | 114.9 ms | 87.4 ms | 215.4 ms | 2.91 | 135.4 ms | 188 |
| greptimedb-pgwire | 607.6 ms |  |  | 40/40 | 167.8 ms | 134.3 ms | 2.18 | 2.79 | 3.95 | 2.28 | 2.40 | 5.47 | 2.84 | 4.11 | 171 |
| inproc-catalog | 753.7 ms |  |  | 40/40 | 83.8 ms | 86.4 ms | 93.7 ms | 566.7 ms | 1.25 | 148.7 ms | 114.9 ms | 212.4 ms | 1.73 | 156.3 ms | 553 |
| inproc-keys | 746.1 ms |  |  | 40/40 | 14.9 ms | 27.9 ms | 62.7 ms | 531.5 ms | 1.13 | 130.1 ms | 94.4 ms | 232.5 ms | 1.72 | 119.9 ms | 557 |
| quack-catalog | 259.5 ms |  |  | 40/40 | 175.8 ms | 355.2 ms | 213.5 ms | 5.26 | 2.36 | 176.6 ms | 123.6 ms | 237.7 ms | 3.42 | 219.4 ms | 234 |
| quack-catalog-naivets | 260.8 ms |  |  | 40/40 | 131.2 ms | 160.5 ms | 168.9 ms | 1.02 | 2.34 | 182.9 ms | 126.8 ms | 258.4 ms | 3.43 | 171.7 ms | 240 |
| quack-parquet | 247.4 ms |  |  | 40/40 | 143.5 ms | 179.0 ms | 217.9 ms | 2.05 | 2.75 | 189.1 ms | 130.9 ms | 283.5 ms | 2.52 | 244.7 ms | 238 |

