# Front-door connectors (demo D4)

**Synthetic data only.** No number here comes from real telemetry, a real Yamcs or F Prime deployment, the real
Kafka VM, real S3 or the lab link.

The question: can the lake sit behind any front door (the system that receives and decodes telemetry) through one
connector contract, lakehouse-wiki ADR 0021 (FD1–FD6)? Three connectors were built on one shared core and run against
this stack (the D0 baseline): a **synthetic** source, **Yamcs** and **F Prime GDS**. Each was fed the same synthetic
spacecraft in its own native format by lakehouse-testbed, and each result was checked against the testbed's answer key.

## The answer

- **Yes, for complete data, through the files path.** All three connectors produced the testbed's ten layouts from
  their own dictionaries, mapped 163 of 163 channels, and their FD4 batch files alone passed 10 of 10 queries in every
  run, including a 6 h day sent as fast as possible [measured].
- **Realtime is complete at 4.7× mission rate for all three** (speed:100 of the tiny tier, ~12,750 samples/s against
  a mission rate of ~2,700 rows/s [arithmetic]): 2,754,000 of 2,754,000 rows, 10/10 [measured]. The front door plus
  connector added p50 17.5 ms (Yamcs) and 34.5 ms (F Prime, of which up to 50 ms is the connector's packet grouping)
  between the spacecraft's send and the frame reaching Kafka [measured].
- **Realtime is not a guarantee.** Driven as fast as possible, Yamcs closed the connector's WebSocket twice and
  realtime got 6 % of the rows; F Prime kept every row but fell 26 s behind [measured]. In both cases FD4 from the
  front door's own archive was complete. The contract should say that the files path is the completeness guarantee
  and FD5 must count reconnects (proposal for ADR 0021).
- **Re-downlinks differ by front door.** Yamcs keeps dumps out of the realtime stream and deduplicates its archive,
  so the lake stayed right. F Prime's GDS passes a dump through as realtime: duplicates in the lake (2/10) until FD4
  with connector-side dedup replaced the day (10/10). An unpaced F Prime dump also lost packets silently inside the
  GDS [measured]. Details below.
- **F Prime needs a calibration sidecar.** Its dictionary has no ground calibration, so 0 of 10 layouts match without
  one and 10 of 10 with the connector-owned sidecar [measured].

## What was run, and on what

| | |
|---|---|
| Host | One cloud container: **4 vCPU, 15.7 GB RAM**, Docker. Kafka, PostgreSQL, Versity, Apache, the front door and the connector on the same host; **no link emulation** |
| Software | DuckDB 2.0.0, DuckLake on PostgreSQL (D0 compose), Yamcs 5.14.3 (Java 21) with yamcs-client 2.2.0, F Prime GDS 4.4.1 (`fprime-gds`, html GUI process on so `recv.bin` is written) |
| Data | lakehouse-testbed 0.2, model 1.1.0, **tiny tier** (6 h, 163 channels in 10 packets, 2,754,000 rows), seed 0. Profiles `clean` and `replay` (gaps then re-downlink of the missed intervals) |
| Native formats | lakehouse-testbed `testbed native` (XTCE, F Prime JSON dictionary + calibration sidecar) and the `ccsds-tcp` / `fprime-tcp` feed sinks; see that repo's `docs/frontdoors.md` |
| Connectors | [lake/frontdoor/](../lake/frontdoor/): `contract.py` (registry, connector interface), `emitter.py` (FD1, FD3, FD4, FD5), `synthetic.py`, `yamcs.py`, `fprime.py` (+ GDS plugin in `fprime_plugin/`), `__main__.py` (CLI) |
| Lake side | One `lakectl ingest` per source (`LAKECTL_SOURCE=<source>` reads `tlm.<source>.rt` / `.dict`), flush 10 s. FD4 files landed with `testbed_adapter.ingest_fd4` (registry → channel_id, then the normal file path) |
| Driver | [testbed/d4/d4.py](../testbed/d4/d4.py) one run, [run_d4.sh](../testbed/d4/run_d4.sh) the matrix, [summarize.py](../testbed/d4/summarize.py) the tables. Every run starts from a fresh lake |
| Correctness | `answers.compare` against the testbed key: `answers/` for clean and files, `answers/realtime/replay` for the replay profile's realtime-only lake |
| Raw results | [testbed/results/2026-12-17-d4/runs.jsonl](../testbed/results/2026-12-17-d4/runs.jsonl); one run discarded for a driver bug is in `invalid-runs.jsonl` with the reason |

Scenarios:

- **clean-paced:** clean profile at speed:100 (~12,750 samples/s). Realtime check, then FD4 export of the day and
  landing over the realtime rows ("realtime + files").
- **replay-paced:** replay profile at speed:100, so realtime misses the gaps (2,523,043 rows). Then the missed
  intervals are re-downlinked: into Yamcs on its `tm_dump` link, into F Prime on the same link (it has one). "After
  dump" is the lake's check once the dump has gone through realtime; then FD4 export and landing.
- **clean-asap:** clean profile as fast as the sink can send (~490–580 k rows/s offered). Realtime check, then FD4
  alone on a fresh lake ("files alone").

```mermaid
flowchart LR
  tb["lakehouse-testbed<br/>synthetic spacecraft"]
  subgraph doors["Front doors"]
    y["Yamcs 5.14.3<br/>XTCE MDB, archive"]
    f["F Prime GDS 4.4.1<br/>JSON dict, recv.bin"]
  end
  subgraph conn["lake/frontdoor (one contract)"]
    cs["synthetic"]
    cy["yamcs.py"]
    cf["fprime.py + plugin"]
    em["emitter: FD1 FD3 FD4 FD5"]
  end
  k[("Kafka<br/>tlm.&lt;source&gt;.rt / .dict")]
  l["lakectl ingest<br/>one per source"]
  fd4["FD4 Parquet + manifest"]
  lake[("DuckLake<br/>PostgreSQL + store")]
  tb -- CCSDS over TCP --> y --> cy
  tb -- F Prime frames over TCP --> f --> cf
  tb -- rows --> cs
  cs --> em
  cy --> em
  cf --> em
  em -- FD3 frames --> k --> l --> lake
  em -- FD4 --> fd4 --> lake
```

## Results

All [measured], one run each, synthetic tiny tier, on the host above.

### Correctness

| Run | Layouts match | Rows out (realtime) | Realtime check | After dump | Realtime + files | Files alone |
|---|---|---|---|---|---|---|
| synthetic clean-paced | yes | 2,754,000 of 2,754,000 | 10/10 |  | 10/10 |  |
| yamcs clean-paced | yes | 2,754,000 of 2,754,000 | 10/10 |  | 10/10 |  |
| fprime clean-paced | yes | 2,754,000 of 2,754,000 | 10/10 |  | 10/10 |  |
| synthetic replay-paced | yes | 2,523,043 of 2,754,000 | 10/10 |  | 10/10 |  |
| yamcs replay-paced | yes | 2,523,043 of 2,754,000 | 10/10 | 10/10 | 10/10 |  |
| fprime replay-paced, dump unpaced | yes | 2,523,043 of 2,754,000 | 10/10 | 3/10 | 8/10 |  |
| fprime replay-paced, dump 50,000 rows/s | yes | 2,523,043 of 2,754,000 | 10/10 | 2/10 | 10/10 |  |
| synthetic clean-asap | yes | 2,754,000 of 2,754,000 | 10/10 |  |  | 10/10 |
| yamcs clean-asap | yes | 174,288 of 2,754,000 | 1/10 |  |  | 10/10 |
| fprime clean-asap | yes | 2,754,000 of 2,754,000 | 10/10 |  |  | 10/10 |

The replay-paced realtime check is against the realtime/replay key (the lake should hold what realtime saw). "Files"
columns are against the full key.

- **Yamcs dump:** the 230,957 re-downlinked rows went to the archive only; the realtime subscription saw none, the
  lake stayed at 2,523,043 rows and 10/10. The archive held each (time, sequence) once, so FD4 had 2,754,000 rows.
- **F Prime dump, unpaced:** the dump went out in a burst. The plugin received ~101 k of the 2.754 M dump rows and
  `recv.bin` held 2,537,531 unique rows, so FD4 was short too (8/10). No warning in any GDS log. ZMQ's high-water
  mark is unlimited in GDS 4.4.1, so that is not the cause; the loss point was not isolated [inference: inside the
  GDS between the TCP adapter and its consumers].
- **F Prime dump at 50,000 rows/s (55 s):** everything arrived, and the plugin forwarded the dump as realtime, so the
  lake had 5,277,043 rows (duplicates) and 2/10 until FD4 (deduplicated by (packet, scet) in the connector) replaced
  the day: 10/10.
- **Yamcs as fast as possible:** Yamcs closed the WebSocket ("Channel full") twice; the connector resubscribed and
  counted both (`yamcs_ws_closed`). 11,788 of 183,600 frames reached Kafka.

### Cost and latency

| Run | Samples/s through connector | Connector CPU s (µs/sample) | Connector peak MB | Front door CPU s | Front door peak MB | Added latency p50 / p99 / max ms |
|---|---|---|---|---|---|---|
| synthetic clean-paced | 12,756 | 32.7 (11.9) | 216 |  |  |  |
| yamcs clean-paced | 12,754 | 121.8 (44.2) | 218 | 22.5 | 529 | 17.5 / 54.8 / 118.2 |
| fprime clean-paced | 12,751 | 30.5 (11.1) | 97 | 87.4 | 1,118 | 34.5 / 91.7 / 112.9 |
| synthetic replay-paced | 11,686 | 30.1 (11.9) | 214 |  |  |  |
| yamcs replay-paced | 11,685 | 110.5 (43.8) | 220 | 21.5 | 519 | 17.9 / 57.9 / 165.6 |
| fprime replay-paced | 11,685 | 33.0 (13.1) | 97 | 107.4 | 1,048 | 35.8 / 93.2 / 137.3 |
| fprime replay-paced, dump 50,000 rows/s | 11,684 | 35.1 (13.9) | 96 | 112.9 | 1,048 | 36.4 / 94.9 / 126.1 |
| synthetic clean-asap | 591,916 | 5.4 (2.0) | 217 |  |  |  |
| yamcs clean-asap | 21,721 | 7.8 (44.6) | 221 | 10.3 | 593 | 2,523 / 4,632 / 4,669 (11,788 frames) |
| fprime clean-asap | 86,029 | 29.6 (10.7) | 179 | 119.0 | 1,184 | 14,404 / 25,980 / 26,289 |

- Connector CPU is the connector process (Yamcs: Python with yamcs-client; F Prime: the plugin process inside the
  GDS; synthetic: includes generating the rows). Front-door CPU and memory are the Yamcs JVM, or all GDS processes
  including the plugin and the html UI. Peak memory is RSS.
- Added latency is the wall time from the testbed writing a frame's bytes to the socket to the connector handing
  the matching FD3 frame to Kafka, over every frame. It does not include Kafka → lake (the 10 s flush dominates that).
- Yamcs's ceiling through the Python client is ~21,700 samples/s, ~8× mission rate; F Prime's plugin ~86,000,
  ~32× [arithmetic from the measured rates and ~2,700 rows/s].

### FD4 export

| Run | FD4 rows | Export s | Rows/s (excl. rebuild) | Archive rebuild s | Landing s |
|---|---|---|---|---|---|
| synthetic clean-paced | 2,754,000 | 1.7 | 1,576,415 | | 11.1 |
| yamcs clean-paced | 2,754,000 | 112.9 | 26,247 | 8.0 | 10.5 |
| fprime clean-paced | 2,754,000 | 25.4 | 108,456 | | 10.7 |
| synthetic replay-paced | 2,754,000 | 2.1 | 1,329,320 | | 12.8 |
| yamcs replay-paced | 2,754,000 | 101.9 | 29,292 | 7.9 | 12.1 |
| fprime replay-paced, dump unpaced | 2,537,531 | 21.4 | 118,733 | | 12.7 |
| fprime replay-paced, dump 50,000 rows/s | 2,754,000 | 35.6 | 77,363 | | 12.9 |
| synthetic clean-asap | 2,754,000 | 1.7 | 1,648,308 | | 7.6 |
| yamcs clean-asap | 2,754,000 | 100.8 | 29,624 | 7.8 | 8.2 |
| fprime clean-asap | 2,754,000 | 22.5 | 122,243 | | 7.9 |

- Yamcs: Parameter Archive rebuild for the interval, then `StreamParameterValues` hour by hour. At ~26–30 k rows/s a
  mission day (233.28 M rows) would take ~2.2–2.5 h to export [arithmetic]. Fine for a nightly replace, too slow to
  re-export a month in one sitting.
- F Prime: the connector reads `recv.bin` (the raw frames the GDS logged) with the GDS's own decoder, applies the
  calibration sidecar and dedups. `channel.log` is ~144–150 bytes per sample, ~35 GB per mission day, and is not
  used [measured size, arithmetic per day].

## Findings for ADR 0021

These are proposals for the wiki's ADR 0021, not decisions.

| Clause | Finding | Evidence |
|---|---|---|
| FD1 topics | One `lakectl ingest` per source (topic pair), and live batch ids carry the source: Kafka offsets restart per topic, so two sources would collide on the same batch key. Done here with `LAKECTL_SOURCE` and a source prefix | Every run [measured] |
| FD2 dictionary | Works for XTCE (Yamcs export) and F Prime JSON; layouts match the testbed's. F Prime has no ground calibration, so the connector owns a calibration sidecar; without it 0/10 layouts match. Name normalisation mapped 163/163 for each | [measured] |
| FD3 frames | Realtime can be lossy (Yamcs closes slow WebSocket clients) or lag (F Prime, 26 s at max). FD5 must count reconnects; the files path is the guarantee | clean-asap [measured] |
| FD3 duplicates | Yamcs dedups re-downlinks and keeps dumps off realtime; F Prime does neither, so re-downlinks reach the lake as duplicates until FD4 replaces the day. Another case for the open realtime-dedup work | replay-paced [measured] |
| FD4 files | FD4 alone was complete for all three in every run where the front door had the data. Landing needs the lake to resolve native names (the registry) to channel ids | [measured] |
| FD4 for F Prime | The GDS writes `recv.bin` only from its GUI process; an unpaced dump lost data silently inside the GDS. Pace dumps into F Prime (50,000 rows/s worked) | [measured] |
| FD5 metrics | Counters per connector (samples in, frames out, unmapped, incomplete, reconnects) served as OpenMetrics; they caught the Yamcs closes | [measured] |
| FD6 out of process | Yamcs and synthetic connectors are separate processes; the F Prime connector runs inside the GDS's own plugin process (still out of the lake's process) | by construction |

Code size, for the "one contract" claim: `yamcs.py` 211 lines, `fprime.py` 270, `synthetic.py` 53; shared
contract, emitter and CLI ~520 lines [measured, `wc -l`]. Lake changes: `LAKECTL_SOURCE`, the batch-key prefix and
`ingest_fd4`.

## What this does not show

- No real front door deployment, no real dictionary, no link emulation, one host. Yamcs and the GDS ran with lab
  settings (no security, default buffers). A larger Yamcs WebSocket buffer, or the Java client, would likely raise
  the 21,700 samples/s ceiling [inference, not run].
- One run per cell; no variance.
- The F Prime unpaced loss was not traced to a component.
- `ingest_fd4` is a stand-in for landing FD4 files with a registry; the production path is the lake writer's
  (ADR 0007).

## Reproduce

```
# lakehouse-testbed: generate tiny-s0 with answer keys (clean + replay profile, realtime/replay key)
# this repo: D0 images built and docker compose up; Java 17+; a venv with
#   pip install -e ../lakehouse-testbed fprime-gds==4.4.1 yamcs-client==2.2.0 psutil confluent-kafka duckdb
#   pip install -e lake/frontdoor/fprime_plugin
TESTBED=../lakehouse-testbed testbed/d4/run_d4.sh data/tiny-s0
python testbed/d4/summarize.py testbed/results/d4/runs.jsonl
```

One cell: `python testbed/d4/d4.py --data data/tiny-s0 --connector yamcs --scenario replay-paced`.
