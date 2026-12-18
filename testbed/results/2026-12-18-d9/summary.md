### Paced rounds

| Run | Realtime checks | Live-end frames | Latency p50 / p99 / max ms | Broker CPU/s | PostgreSQL CPU/s | `lakectl` CPU/s | Broker mean / peak RSS MB | Lake lag p50 / max s |
|---|---|---|---|---|---|---|---|---|
| kafka-clean-10x | n/a (span) | 15,300 | 27.8 / 32.1 / 60 | 0.13 | 0.01 | 0.01 | 422 / 501 | 29 / 60 |
| kafka-clean-1x | n/a (span) | 2,550 | 27.5 / 31.6 / 42 | 0.12 | 0.01 | 0.00 | 483 / 684 | 29 / 60 |
| nisshi-sqlite-clean-100x | 10/10 | 183,600 | 39.8 / 63.5 / 76 | 0.51 | 0.01 | 0.03 | 78 / 91 | 27 / 62 |
| nisshi-sqlite-duplicates-100x | 2/10 | 187,309 | 39.8 / 63.0 / 80 | 0.51 | 0.01 | 0.03 | 72 / 88 | 28 / 62 |
| nisshi-sqlite-clean-10x | n/a (span) | 15,300 | 32.9 / 40.0 / 58 | 0.43 | 0.01 | 0.01 | 67 / 70 | 29 / 60 |
| nisshi-sqlite-clean-1x | n/a (span) | 2,550 | 31.9 / 38.1 / 46 | 0.42 | 0.01 | 0.00 | 64 / 68 | 29 / 60 |
| nisshi-pg-clean-100x | 10/10 | 183,600 | 43.6 / 55.6 / 74 | 0.19 | 0.72 | 0.03 | 71 / 85 | 28 / 62 |
| nisshi-pg-duplicates-100x | 2/10 | 187,309 | 43.4 / 57.2 / 79 | 0.18 | 0.70 | 0.03 | 69 / 86 | 28 / 62 |
| nisshi-pg-clean-10x | n/a (span) | 15,300 | 39.4 / 48.6 / 63 | 0.17 | 0.57 | 0.01 | 61 / 66 | 29 / 60 |
| nisshi-pg-clean-1x | n/a (span) | 2,550 | 38.6 / 49.2 / 130 | 0.18 | 0.46 | 0.00 | 57 / 63 | 29 / 60 |
| iggy-clean-100x | 10/10 | 183,600 | 2.3 / 5.9 / 21 | 0.04 | 0.01 | 0.04 | 144 / 162 | 27 / 61 |
| iggy-duplicates-100x | 2/10 | 187,309 | 2.2 / 5.4 / 15 | 0.04 | 0.01 | 0.04 | 144 / 162 | 27 / 61 |
| iggy-clean-10x | n/a (span) | 15,300 | 1.8 / 5.5 / 10 | 0.04 | 0.01 | 0.01 | 143 / 162 | 29 / 60 |
| iggy-clean-1x | n/a (span) | 2,550 | 1.8 / 4.5 / 8 | 0.04 | 0.01 | 0.01 | 145 / 162 | 29 / 60 |
| nats-clean-100x | 10/10 | 183,600 | 7.4 / 12.7 / 20 | 0.05 | 0.01 | 0.08 | 44 / 50 | 26 / 61 |
| nats-duplicates-100x | 2/10 | 187,309 | 7.4 / 12.8 / 37 | 0.05 | 0.02 | 0.08 | 44 / 50 | 26 / 61 |
| nats-clean-10x | n/a (span) | 15,300 | 2.1 / 4.7 / 10 | 0.02 | 0.01 | 0.02 | 26 / 30 | 30 / 60 |
| nats-clean-1x | n/a (span) | 2,550 | 1.7 / 4.4 / 7 | 0.02 | 0.01 | 0.01 | 22 / 24 | 30 / 60 |
| nats-duplicates-100x-msgid | 2/10 | 185,485 | 8.0 / 13.7 / 29 | 0.05 | 0.01 | 0.08 | 66 / 91 | 26 / 61 |
| kafka-clean-100x-probefix | 10/10 | 183,600 | 28.3 / 33.5 / 56 | 0.14 | 0.01 | 0.03 | 433 / 545 | 27 / 62 |
| kafka-duplicates-100x-probefix | 2/10 | 187,309 | 28.2 / 33.3 / 48 | 0.13 | 0.01 | 0.03 | 433 / 544 | 27 / 62 |
| kafka-clean-10x-linger0 | n/a (span) | 15,300 | 2.8 / 10.4 / 19 | 0.13 | 0.01 | 0.01 | 426 / 521 | 29 / 60 |
| nisshi-sqlite-clean-10x-linger0 | n/a (span) | 15,300 | 8.5 / 18.1 / 38 | 0.44 | 0.01 | 0.01 | 68 / 73 | 29 / 60 |
| nisshi-pg-clean-10x-linger0 | n/a (span) | 15,300 | 18.1 / 34.8 / 67 | 0.19 | 0.34 | 0.01 | 61 / 66 | 29 / 60 |

### Restart

| Broker | Checks | Live-end frames (sent 183,600) | Broker back on its port s | Live-end silence s | Latency p50 / p99 / max ms |
|---|---|---|---|---|---|
| kafka | 10/10 | 183,600 | 1.2 | 6.1 | 28.3 / 3,919 / 6,018 |
| nisshi-sqlite | 10/10 | 183,600 | 0.5 | none over 2 s | 39.2 / 64 / 1,519 |
| nisshi-pg | 10/10 | 183,600 | 0.4 | none over 2 s | 45.5 / 67 / 1,556 |
| iggy | 10/10 | 183,600 | 0.5 | none over 2 s | 2.5 / 13 / 1,786 |
| nats | 10/10 | 183,600 | 0.5 | 12.5 | 7.4 / 9,774 / 12,370 |

### Backlog (day tier)

| Broker | Produce rows/s | Broker CPU s (produce) | Disk MB | Bare drain rows/s | Broker CPU s (bare drain) | `lakectl` drain rows/s | `lakectl` drain s |
|---|---|---|---|---|---|---|---|
| nisshi-sqlite | 289,473 | 7.7 | 141 | 194,907 | 54.6 | 250,515 | 44.0 |
| nisshi-pg | 422,255 | 2.5 | 181 | 1,481,964 | 3.2 | 480,556 | 22.9 |
| nats | 133,273 | 9.9 | 131 | 228,588 | 3.4 | 186,911 | 58.9 |
| iggy | 226,418 | 2.6 | 134 | 1,053,351 | 0.6 | 365,554 | 30.1 |
| kafka | 284,568 | 7.1 | 39 | 1,283,470 | 0.9 | 423,350 | 26.0 |

### Idle (no traffic, 60 s each)

| Broker | Nothing attached: CPU/s, RSS MB | `lakectl` attached | Live-end probe attached |
|---|---|---|---|
| kafka | 0.043, 357 | 0.044, 359 | 0.160, 374 |
| nisshi-sqlite | 0.000, 51 | 0.029, 56 | 0.378, 55 |
| nisshi-pg | 0.000, 48 | 0.015, 54 | 0.164, 54 |
| iggy | 0.033, 133 | 0.034, 139 | 0.035, 139 |
| nats | 0.001, 16 | 0.001, 17 | 0.002, 19 |
| nisshi-pg | 0.000, 48 | 0.015, 51 | 0.165, 50 |
