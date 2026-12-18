# Results: d8

**Synthetic data.** Timings are shown only for queries whose result matched the answer key; ✗ marks a wrong or failed result. Query cells are the median of warm runs (run ≥ 1), or the cold run when there is only one. [measured] on the host in round.json.

## dense-day seed 0: history

| stack | load / feed | ingest rows/s | visible after | checks | Q01 | Q02 | Q03 | Q04 | Q05 | Q06 | Q07 | Q08 | Q09 | Q10 | peak RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| duckdb-parquet | 15.4 ms |  |  | 40/40 | 41.4 ms | 50.5 ms | 82.7 ms | 2.24 | 2.86 | 110.5 ms | 74.6 ms | 122.6 ms | 2.46 | 150.4 ms | 341 |
| iotdb | 243 |  |  | 34/40 | 1.45 | 911.0 ms | 325.6 ms | 94.83 | 111 | 4.36 | 4.51 | ✗ | 47.58 | ✗ | 465 |
| lakehouse-catalog | 71.11 |  |  | 40/40 | 27.3 ms | 39.8 ms | 25.7 ms | 1.10 | 2.51 | 71.1 ms | 51.1 ms | 84.8 ms | 3.29 | 68.1 ms | 1,341 |
| lakehouse-keys | 477.2 ms |  |  | 40/40 | 23.7 ms | 49.2 ms | 39.6 ms | 1.12 | 2.38 | 79.1 ms | 59.1 ms | 121.2 ms | 3.69 | 105.6 ms | 662 |
| questdb-native | 630 |  |  | 40/40 | 816.3 ms | 273.5 ms | 60.0 ms | 2.23 | 33.25 | 2.66 | 2.59 | 5.90 | 10.41 | 6.05 | 217 |
| questdb-parquet | 552 |  |  | 40/40 | 1.41 | 391.5 ms | 509.3 ms | 3.96 | 27.65 | 3.70 | 3.93 | 8.37 | 12.09 | 8.34 | 226 |
| questdb-parquet-zstd | 601 |  |  | 40/40 | 1.81 | 430.6 ms | 892.2 ms | 5.21 | 31.61 | 4.60 | 4.79 | 9.91 | 13.25 | 10.22 | 221 |

- iotdb Q08: StatementExecutionException: 719: There is not enough memory for Query 20261218_063654_01987_1, the contextHolder is org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext,current remaining free memory is 420739B, already reserved memory for this context in total is 150030328B, the memory requested this time is 1156736B
- iotdb Q10: StatementExecutionException: 715: Query was killed by others
