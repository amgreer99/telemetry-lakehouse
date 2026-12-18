| stack | stored as | telemetry MB on disk | load | load rows/s | checks | Q01 cold | Q01 warm | Q03 cold | Q03 warm | ten queries, warm | client peak RSS MB | server RSS MB after | server memory peak MB | server CPU s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| duckdb-parquet | testbed Parquet, 1 file (zstd, 643 row groups, one per channel) | 1,067.8 | 15.4 ms |  | 40/40 | 76.7 ms | 41.4 ms | 83.2 ms | 82.7 ms | 8.19 s | 341 |  |  |  |
| iotdb | IoTDB TsFile | 495.5 | 243.42 s | 865,164 | 34/40 | 799.9 ms | 1.45 s | 572.5 ms | 325.6 ms |  | 465 | 7,570 | 8,320 | 1,580 |
| lakehouse-catalog | our layout: day x packet Parquet (zstd), DuckLake catalog | 234.5 | 71.11 s | 2,961,423 | 40/40 | 374.1 ms | 27.3 ms | 29.5 ms | 25.7 ms | 7.27 s | 1,341 |  |  |  |
| lakehouse-keys | our layout: day x packet Parquet (zstd), static keys | 234.5 | 477.2 ms |  | 40/40 | 398.0 ms | 23.7 ms | 76.9 ms | 39.6 ms | 7.66 s | 662 |  |  |  |
| questdb-native | QuestDB native columns, daily partition | 8,004.0 | 629.65 s | 334,471 | 40/40 | 2.19 s | 816.3 ms | 801.5 ms | 60.0 ms | 64.24 s | 217 | 782 | 13,436 | 1,389 |
| questdb-parquet-zstd | QuestDB Parquet partitions (hourly, ZSTD) | 514.4 | 601.41 s | 350,179 | 40/40 | 1.82 s | 1.81 s | 840.3 ms | 892.2 ms | 82.72 s | 221 | 775 | 13,566 | 1,395 |
| questdb-parquet | QuestDB Parquet partitions (hourly, LZ4_RAW) | 1,188.7 | 552.17 s | 381,401 | 40/40 | 1.31 s | 1.41 s | 710.1 ms | 509.3 ms | 70.34 s | 226 | 933 | 13,082 | 2,494 |

Testbed file: 1,067.8 MB for 210,600,000 rows. duckdb-parquet and lakehouse-keys have no load of their own (files read in place; the keys path reuses the catalog stack's close-day), so their load column is the adapter's setup only. Server columns are the container's cgroup: RSS is anonymous memory after the last query, the peak also counts page cache, CPU covers load and queries.
