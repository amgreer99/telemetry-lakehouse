# Broker bake-off (demo D9)

**Synthetic data only.** No number here comes from real telemetry, the real Kafka VM, real S3 or the lab link. This
is demo D9 from the wiki's `landscape/demo-candidates.md`: the L2 broker swapped under an unchanged stack. Apache
Kafka 4.1 (the D0 baseline) against [Nisshi](https://github.com/nisshi-io/nisshi) on SQLite and on PostgreSQL,
[Apache Iggy](https://iggy.apache.org/) and [NATS JetStream](https://nats.io/), all carrying the same ADR 0008 typed
frames into the same `lakectl` and judged by the same testbed answer key. It is measured against the D0 baseline in
[testbed.md](testbed.md) and the D1 numbers in [d1-ingest.md](d1-ingest.md), not re-derived.

## Answer first

1. **Every broker delivered every frame, through every test.** All five setups scored 10 of 10 on the clean feed at
   100× (12,750 rows/s offered, 4.7× the mission's ~2,700 rows/s), lost nothing and doubled nothing when the broker
   was restarted in the middle of a feed, and drained an 11 M-row backlog [measured]. With duplicate deliveries all
   five scored 2 of 10, exactly as D0 and D1 found: no broker fixes our duplicates. NATS's own deduplication
   (`Nats-Msg-Id`) removed the 1,824 exact copies but none of the resends, so it still scored 2 of 10 [measured].
   **Correctness does not separate the brokers; rate, cost and the client code do.**
2. **Rate is never the problem.** The slowest path, `lakectl` draining NATS through the Python client, still ran at
   187,000 rows/s, 69 times the mission rate; the fastest bare consumers read Kafka and Nisshi-on-PostgreSQL at 1.3–1.5 M
   rows/s [measured, arithmetic]. Where a broker is slower, it is the Python client (NATS) or the broker's own store
   (Nisshi on SQLite, 195,000 rows/s with the broker busy), not the network.
3. **Time to the live edge is set by the producer, not the broker, for the Kafka-protocol brokers.** A consumer at
   the live end saw Kafka frames 28 ms (p50) and 33 ms (p99) after the feeder sent them at 100×, which is the C2
   producer's 25 ms `linger.ms`; Nisshi added about 12–15 ms on top (p50 40 ms on SQLite, 44 ms on PostgreSQL).
   Iggy (2.3 / 5.9 ms) and NATS (7.4 / 12.7 ms) clients do not linger. With the linger off (10×), the live end saw Kafka at 2.8 / 10.4 ms, Nisshi on SQLite 8.5 / 18 ms and on PostgreSQL 18 / 35 ms [measured]. All are far
   inside the live edge's needs; the lake itself is still a minute behind because of the 60 s batch timer (lag p50
   26–28 s, max 60–62 s on every broker, as in D0).
4. **Idle cost is small for every broker until a consumer polls hard, and then Nisshi pays most.** With no
   traffic and only `lakectl` attached, Kafka used 0.044 of a core (359 MB), Nisshi 0.015–0.029 (51–56 MB; on
   PostgreSQL another 0.02 in PostgreSQL), Iggy 0.034 (139 MB), NATS 0.001 (17 MB) [measured]. Add a consumer
   that asks for new data every 10 ms (our live-end probe) and Kafka rises to 0.16, Nisshi on SQLite to 0.38, and
   Nisshi on PostgreSQL to 0.165 **plus 0.21 in the lake's PostgreSQL**, while Iggy and NATS do not move
   [measured]. The live edge uses librdkafka's default 500 ms fetch wait, so it would sit near the first set of
   figures [inference]. The paced-run CPU columns below include the probe, which is why Nisshi looks busy there.
5. **A restart is short everywhere; the producer decides what it costs.** `docker restart` of the broker in the
   middle of a 100× feed: Nisshi, Iggy and NATS were back on their port in 0.4–0.5 s, Kafka in 1.2 s. The live-end
   consumer saw a silence of 6.1 s on Kafka and 12.5 s on NATS, and none longer than 2 s on Nisshi or Iggy; the
   worst frame latency was 1.5–1.8 s on Nisshi and Iggy, 6.0 s on Kafka and 12.4 s on NATS. Every run kept 10 of 10
   [measured]. The Kafka and NATS silences are their clients' reconnect back-off, not the broker [inference].
6. **The protocol is the asset.** Nisshi needed no code change anywhere: the feeder, `lakectl` and the probe used
   the same Kafka client against it. Iggy and NATS needed a new source in `lakectl` (67 and 61 lines, in
   `lakecore/brokers.py`), a new producer in the testbed (about 100 lines each), and would need the same again for
   the C2 producer and the live edge, which were not ported [measured: what this demo wrote]. That matches the
   research's "three clients to rewrite".

**What it means for [ADR 0007](https://github.com/amgreer99/lakehouse-wiki/blob/main/decisions/0007-ingest-kafka-plus-files.md)**: nothing here argues
for leaving Kafka. Iggy and NATS are lighter and quicker to the live edge, but both cost three client rewrites for a
latency gain the live edge does not need. Nisshi is the only drop-in: it uses a seventh of Kafka's memory, adds 6–15 ms at the live
end, costs more CPU than Kafka for each fetch it serves, and on PostgreSQL it puts that cost on the catalog
database. It is the light broker to use on laptops and in CI, where the research already placed it. The research's lean (keep a Kafka-protocol
broker, swap only if the VM lacks headroom) stands.

## What ran, and where

| | |
|---|---|
| Box | One cloud container, 4 vCPU, 15.7 GB RAM, Docker 29.9; everything on one host, no link emulation (the box type of D0 and D1) |
| Data | lakehouse-testbed 0.2 + this branch, model 1.0.0, seed 0: `tiny` (6 h, 2.75 M rows, 183,600 frames) for paced runs; `day` (11.0 M rows, 734,400 frames, 72 MB of frames) for the backlog |
| Kafka | apache/kafka 4.1.0, the D0 stack's broker (KRaft, one node), host listener `:29092`; producer as the C2 producer: `linger.ms` 25, zstd, `acks=all`, idempotent |
| Nisshi | 0.9.1 (tag `v0.9.1`, Apache-2.0), **built from source** (`cargo build --release`, default features, 21.5 min on this box; 227 MB binary, 183 MB stripped), because its image is on ghcr.io, whose blob host this sandbox cannot reach. `--storage-engine sqlite:///data/nisshi.db`, or `postgres://…/nisshi`: a database in the lake's own PostgreSQL 18 |
| Iggy | server 0.10.0 (`apache/iggy:latest`, built 2026-11-07), Python SDK `apache-iggy` 0.10.0. Default config; **refuses to start under Docker's default seccomp profile** (it needs `io_uring`), so it ran with `--security-opt seccomp=unconfined` |
| NATS | nats-server 2.14 (`nats:2.14-alpine`, `-js`), file storage, Python client `nats-py` 2.17.0 |
| Writer | `lakectl ingest` from this branch, DuckDB 2.0.0, DuckLake on PostgreSQL 18, files through Versity; one container on the host network, 60 s batch timer (5 s in drains) |
| Harness | `testbed round` (a check counts only if it matches the answer key) driven by `testbed/d9/d9.py`, which adds a live-end probe, CPU/RSS sampling of the broker, PostgreSQL and `lakectl`, the broker restart, the backlog drains and the idle measurement |

How each broker carries a frame (the frame bytes are identical on all of them, one encoder in the testbed):

| | Kafka, Nisshi | NATS JetStream | Iggy |
|---|---|---|---|
| Realtime | topic `tlm.rt`, key = packet, timestamp = ert | stream `TLM_RT`, subject `tlm.rt`; headers `ert`, `key` | stream `tlm`, topic `rt`, partition 0; user headers `ert`, `key` |
| Dictionary | compacted topic `tlm.dict` | stream `TLM_DICT`, one message kept per subject `tlm.dict.<key>` | topic `dict`; no compaction, readers keep the last record per key |
| Where `lakectl` keeps its place | Kafka offset, in the lake's catalog commit (ADR 0007) | stream sequence − 1, same place | partition offset, same place |
| Producer acknowledgement | `acks=all`, idempotent | every publish acked, 2,000 in flight | each 1,000-message send awaited |

Because `lakectl` stores its offset in the same catalog commit as its files, it needs nothing from the broker but
"read from offset N", which all three have. Neither consumer groups nor broker-side offsets were used.

After the runs, `lakectl` was merged with demo D6's OpenTelemetry changes (which landed meanwhile; the broker
source now also carries Kafka headers, the topic end for the lag gauge and D6's optional offset copy). The merged
writer was checked again on Kafka and NATS at 100×: 10 of 10 on both (`merge-check-*` rows); D6's telemetry itself
was not re-run.

Only one broker ran at a time; the stack was reset (empty lake, empty topics) before every run. Raw rows:
`testbed/results/2026-12-18-d9/` (`rounds.jsonl`, `backlog.jsonl`, `idle.jsonl`, `summary.md`, and each run's testbed round under `rounds/`; `smoke/` holds the first end-to-end check of each broker).

## 1. Paced rounds through the whole stack

The tiny tier fed at 1×, 10× and 100× through each broker into `lakectl`, then the ten queries against the answer key.
1× and 10× feed only the first 5 and 30 minutes of data (rate and latency only, no checks, as in D0). The probe is a
consumer at the live end of `tlm.rt` (what the live edge does); latency is its receive time minus the feeder's send
stamp (`t_send_us` header, same host clock).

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

[measured], one run each. CPU per second is the process's CPU seconds over the run's wall time (feed, wait for
visibility, queries), so it includes whatever the broker does while consumers poll it.

The C2 producer's `linger.ms` of 25 is in every Kafka-protocol row above. With it off (the `-linger0` rows, 10×), the
live end saw Kafka at 2.8 ms p50 and Nisshi at 8.5 ms (SQLite) and 18 ms (PostgreSQL): Nisshi's own cost per
produce, which the 25 ms linger hides [measured]. The first Kafka 100× runs are not in the table: their probe was
broken (below), and the `-probefix` rows are the same runs again.

What it says:

- **Correctness is the same on every broker**: 10/10 clean, 2/10 with duplicates (the eight failing queries count
  duplicates, as in D0/D1), 10/10 after a restart.
- **The latency table is a client table.** The Kafka-protocol figures sit on top of the C2 producer's 25 ms linger;
  the NATS figure at 100× grows to 7 ms because the feeder publishes a whole pacing chunk before the first ack
  returns, and falls to 2 ms at 10× and 1× [measured]. A Kafka probe written with `consume(1000, timeout=0.2)`
  first reported 128 ms p50 on Kafka and Nisshi; that call waits for 1,000 messages or its timeout. Fixed to
  `poll()`, and the Kafka rounds were run again; the first rows are kept in `rounds.jsonl` with the old labels.
- **Nisshi's CPU does not follow the data rate.** On SQLite it held 0.42–0.51 of a core at 1×, 10× and 100× alike;
  on PostgreSQL 0.17–0.19 in the broker and 0.46–0.72 in PostgreSQL. Section 4 shows this is the cost of
  answering the probe's fetches every 10 ms, not of carrying data.

## 2. Backlog: produce, then drain

The whole `day` tier (11.0 M rows) produced as fast as the feeder goes with nothing consuming, then read back twice:
a bare consumer that decodes every frame and writes nothing, and `lakectl` with 5 s batches until every row is
visible in the catalog (D1's drain, one worker).

| Broker | Produce rows/s | Broker CPU s (produce) | Disk MB | Bare drain rows/s | Broker CPU s (bare drain) | `lakectl` drain rows/s | `lakectl` drain s |
|---|---|---|---|---|---|---|---|
| nisshi-sqlite | 289,473 | 7.7 | 141 | 194,907 | 54.6 | 250,515 | 44.0 |
| nisshi-pg | 422,255 | 2.5 | 181 | 1,481,964 | 3.2 | 480,556 | 22.9 |
| nats | 133,273 | 9.9 | 131 | 228,588 | 3.4 | 186,911 | 58.9 |
| iggy | 226,418 | 2.6 | 134 | 1,053,351 | 0.6 | 365,554 | 30.1 |
| kafka | 284,568 | 7.1 | 39 | 1,283,470 | 0.9 | 423,350 | 26.0 |

[measured], one run each; produce and drain rates on a 4-vCPU box running the feeder or reader on the same CPUs.
Disk is allocated bytes for the topic data (for Nisshi on PostgreSQL, `pg_database_size`). PostgreSQL itself spent
9.1 s producing and 3.9 s serving the bare drain for Nisshi, and under 1 s for every other broker.

- **The feeder, not the broker, set the produce rate for Kafka and Nisshi-on-PostgreSQL** (285,000–422,000 rows/s
  against a feeder that tops out near 470,000 in D1). NATS (133,000) and Iggy (226,000) produce through Python
  async clients that await acks per publish window; their brokers used 2.6–9.9 CPU seconds, so the client was the
  limit [measured; inference for the attribution].
- **Draining: Kafka (1.28 M rows/s), Nisshi on PostgreSQL (1.48 M) and Iggy (1.05 M) are effectively free for the
  broker** (0.6–3.2 broker CPU seconds for 11 M rows). Nisshi on SQLite is the one broker-bound path: 195,000 rows/s
  with 55 broker CPU seconds. NATS's 229,000 is the `nats-py` pull consumer, with the server at 3.4 s [measured].
- **Through `lakectl`, Kafka is fastest** (423,000 rows/s, close to D1's 540,000 with 2 M-row batches), then
  Nisshi-PostgreSQL 481,000, Iggy 366,000, Nisshi-SQLite 251,000, NATS 187,000. All are 69–178 times the mission
  rate [arithmetic].
- **Kafka stores the frames compressed** (39 MB for 72 MB of frames, the producer's zstd); Nisshi, Iggy and NATS kept
  them uncompressed, 131–181 MB [measured]. Nisshi decompresses every batch to validate it and stores records
  (its docs, `docs/storage.md`).

## 3. Restart in the middle of a feed

`docker restart -t 10` of the broker 60 s into a 100× feed; the feeder, `lakectl` and the probe stay up and must
recover on their own. The NATS and Iggy feeders retry a failed publish for up to 300 s; the Kafka feeder relies on
librdkafka's own retries (idempotent producer).

| Broker | Checks | Live-end frames (sent 183,600) | Broker back on its port s | Live-end silence s | Latency p50 / p99 / max ms |
|---|---|---|---|---|---|
| kafka | 10/10 | 183,600 | 1.2 | 6.1 | 28.3 / 3,919 / 6,018 |
| nisshi-sqlite | 10/10 | 183,600 | 0.5 | none over 2 s | 39.2 / 64 / 1,519 |
| nisshi-pg | 10/10 | 183,600 | 0.4 | none over 2 s | 45.5 / 67 / 1,556 |
| iggy | 10/10 | 183,600 | 0.5 | none over 2 s | 2.5 / 13 / 1,786 |
| nats | 10/10 | 183,600 | 0.5 | 12.5 | 7.4 / 9,774 / 12,370 |

[measured], one run each. "Silence" is the probe's longest gap with no frame while the feed was running.

- **Nothing was lost or doubled anywhere.** Each probe saw exactly 183,600 frames and every run scored 10 of 10.
  For Kafka that is the idempotent producer; for NATS and Iggy the restart happened to lose no acknowledged
  publish, and no publish was retried after it was stored (a retried NATS publish is stored twice unless
  `Nats-Msg-Id` is set; an Iggy resend likewise) [measured; doc for the failure mode].
- **Who waits is the client.** Nisshi and Iggy were back in half a second and the probe hardly noticed. Kafka's
  broker took 1.2 s, and librdkafka's reconnect back-off made it 6 s; nats-py's default reconnect wait (2 s, with
  jitter, across several connections) made it 12.5 s [inference from the client defaults].
- **`lakectl` needs no help.** It reads by offset with no consumer group, so the 45 s consumer-group stall round 3
  measured on Kafka cannot happen; every writer caught up within one batch after the restart [measured: lag max
  60–62 s in every restart run].

## 4. What an idle broker costs

The broker alone for 60 s with no traffic, then with `lakectl` attached (librdkafka's default 500 ms fetch wait, or
the NATS and Iggy sources in `lakecore/brokers.py`), then with the live-end probe attached (10 ms fetch wait on
the Kafka protocol, a push subscription on NATS, 200 ms long polls on Iggy). PostgreSQL measured for Nisshi on
PostgreSQL only, in a separate run.

| Broker | Nothing attached: CPU per second, RSS MB | `lakectl` attached | Live-end probe attached |
|---|---|---|---|
| Kafka | 0.043, 357 | 0.044, 359 | 0.160, 374 |
| Nisshi, SQLite | 0.000, 51 | 0.029, 56 | 0.378, 55 |
| Nisshi, PostgreSQL | 0.000, 48 (PostgreSQL 0.001) | 0.015, 51 (PostgreSQL 0.022) | 0.165, 50 (PostgreSQL 0.208) |
| Iggy | 0.033, 133 | 0.034, 139 | 0.035, 139 |
| NATS | 0.001, 16 | 0.001, 17 | 0.002, 19 |

[measured], one run each.

- **Kafka's JVM costs memory, not CPU**: 357 MB and 0.04 of a core doing nothing. NATS is the lightest at 16 MB.
- **Every fetch is work for Nisshi.** A consumer that polls every 10 ms costs it 0.38 of a core on SQLite and,
  on PostgreSQL, 0.17 in the broker plus 0.21 in PostgreSQL: each empty fetch reaches the store [measured;
  inference for the mechanism]. Kafka answers the same polls from memory for 0.12. With Nisshi in front of the
  catalog's PostgreSQL, every consumer's fetch setting becomes a catalog-load setting.
- **Iggy holds about 0.03 of a core whatever happens** (its thread-per-core runtime), and NATS's push delivery
  makes a live consumer nearly free.

## 5. Setup and code

| | Kafka 4.1 | Nisshi 0.9.1 | Iggy 0.10 | NATS 2.14 |
|---|---|---|---|---|
| To run it here | one image, 13 KRaft settings (D0) | binary built from source (21.5 min); one command: listener, advertised listener, storage URL. PostgreSQL store: one `CREATE DATABASE` in the lake's server | one image plus `seccomp=unconfined` (io_uring), root user and password from the environment | one image, `-js -sd /data` |
| Topics or streams | created by `lakectl init` | created by `lakectl init`'s Kafka admin calls, unchanged | stream and two topics, created by our producer | two streams, created by our producer |
| Our code changed | none | **none** | `lakectl` source 67 lines; testbed producer ~100 lines; C2 producer and live edge **not ported** | `lakectl` source 61 lines; testbed producer ~100 lines; C2 producer and live edge **not ported** |
| Python client | confluent-kafka (librdkafka, C) | same | `apache-iggy` (Rust extension, async only) | `nats-py` (pure Python, async only) |
| Security as documented | TLS, SASL, ACLs | TLS and SASL SCRAM; **no authorizer**: any user who logs in can use every API | TLS, users and permissions | TLS, accounts, users, permissions |
| Missing for us | | transactions (we use none); ACLs | Kafka protocol (its gateway is not a working bridge yet, per the wiki page) | Kafka protocol; no lake sink |

Small findings:

- **Nisshi's binary is not 40 MB at default features.** The wiki page's "~40 MB static binary" is the author's
  figure; the default build here (PostgreSQL, libSQL and object-store engines) was 183 MB stripped [measured].
  Its RSS, 57–112 MB, is close to the claimed 20 MB only before traffic.
- **Nisshi applies retention every 10 minutes on PostgreSQL and SQLite** [doc, `docs/compatibility.md`]. The
  testbed's frames carry a past `ert` as their timestamp, so a 3-day `retention.ms` would delete a backlog of old
  frames, as it did on Kafka in D1. The drains here used unlimited retention.
- **Iggy's async SDK builds its awaitables eagerly**: `client.send_messages(...)` outside a running event loop
  raises `no running event loop` even when handed to `run_until_complete`. Wrapping each call in a coroutine fixes
  it; it cost one failed drain run here.
- **`lakectl` now refuses to commit a batch while frames with unknown layouts are parked.** The old loop could
  commit offsets past a parked frame; a crash before the dictionary arrived would then skip it. Found while adding
  the broker sources; no run hit it.
- **`lakectl`'s Kafka consumer now sets `auto.offset.reset=earliest`**, the fix D1 named: with librdkafka's
  default (`latest`) an offset below the topic's start silently jumped to the end.

## Against the research

| Research claim | Source | D9 result | Verdict |
|---|---|---|---|
| Nisshi: producer and consumers work unchanged, because it speaks the Kafka protocol | landscape/nisshi | Feeder, `lakectl` and probe ran against it with no change; `lakectl init`'s topic creation worked too | **Confirms** |
| Nisshi: ~40 MB static binary, ~20 MB RAM | landscape/nisshi (author's figures) | 183 MB stripped at default features; 57–112 MB RSS under load | **Refines**: figures depend on build features and load |
| Nisshi can reuse the PostgreSQL we already run | landscape/nisshi | It works, but in these runs it kept the lake's PostgreSQL 0.5–0.7 of a core busy at every rate | **Confirms, with a cost** the page marked as "PostgreSQL load from the log" |
| Nisshi: throughput on PostgreSQL storage at our rate is untested (C6 "?") | landscape/nisshi | 100× the mission rate with 10/10; 1.48 M rows/s bare drain, 422,000 rows/s produce (feeder-bound) | **Answered**: ample |
| Nisshi: TLS being reworked, ACLs not implemented (2026-03) | landscape/nisshi | 0.9.1 docs: TLS and SCRAM present, still no authorizer, no transactions | **Updates** the page |
| Iggy: not Kafka-compatible; adopting it means rewriting the three L2 clients | landscape/apache-iggy | Two of three written here (`lakectl` source, producer); the live edge not ported | **Confirms** |
| Iggy: p99 of a few ms (vendor benchmark) | landscape/apache-iggy | p99 4.5–5.9 ms at 1×–100× through the Python SDK | **Confirms** at our rates |
| NATS: dedup by message id | landscape/nats-jetstream | Removes exact copies only (1,824); resends with new sequence numbers stay, 2/10 | **Confirms**, and shows it does not answer our duplicate question |
| NATS: compare restart catch-up with Kafka's 45 s consumer-group stall | landscape/nats-jetstream, round3/kafka | Kafka 6.1 s, NATS 12.5 s of silence at the live end, both client reconnect; `lakectl` has no stall on any broker because it reads by offset | **Answers**: no broker stalls `lakectl`; NATS's default client reconnect was the slowest |
| "The protocol is the asset, the broker is swappable" | landscape/transport-ingest-review | Nisshi swapped with zero code change; Iggy and NATS took new code in every client | **Confirms** |
| D9 is low priority because the transport research confirmed Kafka | landscape/demo-candidates | No result here argues for leaving Kafka | **Confirms** |

Not tested: AutoMQ and Inkless (optional in the demo list), Iggy and NATS clustering, Nisshi on S3 or in memory,
broker TLS or authentication on any broker, the live edge ported to Iggy or NATS, disk-full and long-retention
behaviour, and anything over the lab link.

## Reproduce

```bash
cd telemetry-lakehouse
pip install -e '../lakehouse-testbed[dev,brokers]' psycopg2-binary psutil duckdb==2.0.0 duckdb-extension-ducklake==2.0.0 \
    duckdb-extension-httpfs==2.0.0 duckdb-extension-postgres-scanner==2.0.0
for t in tiny day; do testbed generate --tier $t --out data/$t-s0; done
git clone --branch v0.9.1 https://github.com/nisshi-io/nisshi /tmp/nisshi && (cd /tmp/nisshi && cargo build --release --bin nisshi)
NISSHI_BIN=/tmp/nisshi/target/release/nisshi testbed/d9/run_d9.sh        # every broker: 4 paced rounds, restart, backlog
NISSHI_BIN=/tmp/nisshi/target/release/nisshi testbed/d9/run_d9_extra.sh  # backlog re-runs, Kafka probe re-run, no-linger, idle
python testbed/d9/summarise.py results/d9                                # the tables on this page
```
