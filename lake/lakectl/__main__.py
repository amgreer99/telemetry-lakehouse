"""lakectl: the one writer of telemetry (D5, D7).

  python -m lakectl init        create bucket, topics, catalog, dictionary, passes, runs; load history as closed days
  python -m lakectl ingest      consume tlm.rt, commit minute batches to live/ with the Kafka offsets in the same commit
  python -m lakectl close-due   close every past day that is still live ("replay arrived": replay beats realtime)
  python -m lakectl close-day D close one day (add --force to reprocess a day that is already closed: same keys)
  python -m lakectl status      day states and table sizes

The replay that closes a day is produced by the deterministic simulator (lakecore.sim) instead of real replay
files; everything after that (dedup, day x packet files, rollups, one commit, live cleanup) is the designed path.
"""
import datetime as dt
import os
import shutil
import sys
import tempfile
import time

import boto3
from botocore.config import Config

from lakecore import catalog, config, duck, keys, otel, sim

AUTHOR = "lakectl"
PARQUET = "FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, PARQUET_VERSION v2"


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def s3():
    return boto3.client("s3", endpoint_url=f"http://{config.S3_ENDPOINT}", aws_access_key_id=config.S3_KEY,
                        aws_secret_access_key=config.S3_SECRET, region_name="us-east-1",
                        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))


def wait_for_services():
    import socket
    for host, port in [(config.PG_HOST, int(config.PG_PORT)), tuple(config.S3_ENDPOINT.split(":")),
                       config.KAFKA.split(",")[0].split(":")]:
        for _ in range(120):
            try:
                socket.create_connection((host, int(port)), timeout=2).close()
                break
            except OSError:
                time.sleep(1)
        else:
            sys.exit(f"{host}:{port} not reachable")


def writer():
    c = duck.connect()
    duck.attach_writer(c)
    sim.install(c)
    return c


def today():
    return dt.datetime.now(dt.timezone.utc).date()


def day_ms(day):
    return int(dt.datetime(day.year, day.month, day.day, tzinfo=dt.timezone.utc).timestamp() * 1000)


def load_dict_from_lake(c):
    c.execute("CREATE OR REPLACE TEMP TABLE sim_dict AS SELECT * FROM lake.ref.channels WHERE dict_version = 1")


def write_rollups(c, src_table, day):
    """60 s and 1 h M4 rollups (first/min/max/last with their times) for one closed day."""
    k60, k1h = keys.rollup_key("60s", day), keys.rollup_key("1h", day)
    c.execute(f"""CREATE OR REPLACE TEMP TABLE r60 AS
      SELECT channel_id, time_bucket(INTERVAL 60 SECOND, scet) AS bucket, count(*)::INTEGER AS n,
             min(scet) AS t_first, arg_min(v, scet) AS eu_first, arg_min(scet, v) AS t_min, min(v) AS eu_min,
             arg_max(scet, v) AS t_max, max(v) AS eu_max, max(scet) AS t_last, arg_max(v, scet) AS eu_last,
             avg(v) AS eu_avg, max(alarm) AS alarm_max, now()::TIMESTAMP AS loaded_at
      FROM (SELECT channel_id, scet, coalesce(eu, dn::DOUBLE) AS v, alarm FROM {src_table}) GROUP BY ALL""")
    c.execute(f"COPY (SELECT * FROM r60 ORDER BY channel_id, bucket) TO '{k60}' ({PARQUET})")
    c.execute(f"""COPY (SELECT channel_id, time_bucket(INTERVAL 1 HOUR, bucket) AS bucket, sum(n)::INTEGER AS n,
             min(t_first) AS t_first, arg_min(eu_first, t_first) AS eu_first, arg_min(t_min, eu_min) AS t_min, min(eu_min) AS eu_min,
             arg_max(t_max, eu_max) AS t_max, max(eu_max) AS eu_max, max(t_last) AS t_last, arg_max(eu_last, t_last) AS eu_last,
             sum(eu_avg * n) / sum(n) AS eu_avg, max(alarm_max) AS alarm_max, now()::TIMESTAMP AS loaded_at
      FROM r60 GROUP BY ALL ORDER BY channel_id, bucket) TO '{k1h}' ({PARQUET})""")
    return k60, k1h


def set_day_state(c, day, state, files, rows):
    c.execute("DELETE FROM lake.ops.day_state WHERE dataset = ? AND day = ?", [config.DATASET, day])
    c.execute("INSERT INTO lake.ops.day_state VALUES (?, ?, ?, ?, ?, now())", [config.DATASET, day, state, files, rows])


def close_day(c, day, force=False, replay_sql=None, window=None):
    """Replay closes the day; one span per close with a child per stage (D6). See _close_day."""
    t = otel.Timer()
    with otel.span("close day", **{"lake.day": str(day), "lake.force": force, "lake.partial": window is not None}) as sp:
        n = _close_day(c, day, force, replay_sql, window, sp)
    if n is not None:
        a = {"lake.reprocess": force, "lake.partial": window is not None}
        otel.histogram("lake.close_day.duration", "s", "Close-day wall time", [1, 5, 10, 30, 60, 120, 300, 600]).record(t(), a)
        otel.counter("lake.close_day.rows", "{row}", "Rows written by close-day").add(n, a)
        otel.counter("lake.close_day.days", "{day}", "Days closed").add(1, a)


def _close_day(c, day, force, replay_sql, window, sp):
    """Replay closes the day (D7).

    replay_sql: SQL returning the replay's rows in the telemetry schema (src = 2). The default is the deterministic
    simulator; the testbed adapter passes the testbed's files instead (lake/testbed_adapter.py).
    window: (t0, t1) naive UTC timestamps when the replay covers only part of the day. Lake rows inside the window
    are dropped whatever their source (the replay overwrites that interval); rows outside it are kept.

    The day is built one packet at a time, so memory is bounded by the largest packet, not the whole day (D0 measured
    11.5 GB for one mission-density day held whole). Dedup partitions by (channel_id, scet) and a channel belongs to
    one packet, so the files are the same as building the whole day at once.
      1. Before the transaction: one streaming pass splits the replay and the lake's rows for the day into local
         staging files by packet. The lake rows must be read here, before the DELETE below ends them.
      2. In the transaction: end the day's files, then for each packet dedup its staging files and write its
         day x packet file. Rollups are read back from those files.
    """
    st = c.execute("SELECT state FROM lake.ops.day_state WHERE dataset = ? AND day = ?", [config.DATASET, day]).fetchall()
    if st and st[0][0] in ("promoted", "verified") and not force:
        log(f"{day} already {st[0][0]}; skip (use --force to reprocess in place)")
        sp.set_attribute("lake.skipped", True)
        return None
    t = time.time()
    t0 = day_ms(day)
    load_dict_from_lake(c)
    if window:      # partial replay: keep every lake row outside the window, drop every lake row inside it
        keep, kp = "AND (scet < ?::TIMESTAMP OR scet >= ?::TIMESTAMP)", [day, day, *window]
    else:           # whole-day replay: keep the realtime and C2-file rows; the dedup below lets replay win
        keep, kp = "AND src < 2", [day, day]
    stage = tempfile.mkdtemp(prefix=f"close-{day}-", dir=config.CLOSE_STAGE_DIR)
    stage_span = tx = None
    try:
        # 1. replay (src 2) plus whatever realtime/C2-file rows are in live/ for the day, split by packet
        stage_span = otel.Stage("stage replay and live rows")
        c.execute(f"""COPY (
          SELECT u.*, d.packet FROM (
            SELECT * EXCLUDE (packet) FROM ({replay_sql or sim.rows_sql(t0, t0 + 86_400_000, src=2)})
            UNION ALL BY NAME
            SELECT * FROM lake.tlm.telemetry WHERE scet >= ?::TIMESTAMP AND scet < ?::TIMESTAMP + INTERVAL 1 DAY {keep}) u
          JOIN sim_dict d USING (channel_id))
          TO '{stage}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (packet), WRITE_PARTITION_COLUMNS false)""", kp)
        stage_span.end()
        packets = sorted(int(e.split("=", 1)[1]) for e in os.listdir(stage) if e.startswith("packet="))
        live_files = [r[0] for r in c.execute(f"""SELECT path FROM __ducklake_metadata_lake.ducklake_data_file
                       WHERE end_snapshot IS NULL AND path LIKE '%/live/{config.DATASET}/day={day}/%'""").fetchall()]
        tx = otel.Stage("write day files and commit", **{"lake.packets": len(packets), "lake.live_files": len(live_files)})
        c.execute("BEGIN")
        # End the day's current files first (DuckLake ends whole files; no delete files). This must run before the
        # files below are written: on a reprocess they overwrite the same keys, and the catalog still holds the old sizes.
        c.execute("DELETE FROM lake.tlm.telemetry WHERE scet >= ?::TIMESTAMP AND scet < ?::TIMESTAMP + INTERVAL 1 DAY", [day, day])
        for tbl in ("rollup_60s", "rollup_1h"):
            c.execute(f"DELETE FROM lake.tlm.{tbl} WHERE bucket >= ?::TIMESTAMP AND bucket < ?::TIMESTAMP + INTERVAL 1 DAY", [day, day])
        # 2. one packet at a time: replay beats C2 file beats Kafka
        paths, n = [], 0
        for p in packets:
            k = keys.day_key(day, p)
            n += c.execute(f"""COPY (SELECT * FROM read_parquet('{stage}/packet={p}/*.parquet', hive_partitioning = false)
                  QUALIFY row_number() OVER (PARTITION BY channel_id, scet ORDER BY src DESC, loaded_at DESC) = 1
                  ORDER BY channel_id, scet) TO '{k}' ({PARQUET})""").fetchall()[0][0]
            paths.append(k)
        k60, k1h = write_rollups(c, f"read_parquet({paths!r})" if paths else "(FROM lake.tlm.telemetry LIMIT 0)", day)
        catalog.commit_message(c, AUTHOR, f"close day {day}: {len(paths)} day x packet files, {n} rows" + (" (reprocess)" if force else ""))
        for k in paths:
            catalog.register(c, k)
        catalog.register(c, k60, "rollup_60s")
        catalog.register(c, k1h, "rollup_1h")
        set_day_state(c, day, "promoted", len(paths), n)
        with otel.span("catalog commit", **{"lake.files": len(paths) + 2, "db.system.name": "postgresql"}):
            c.execute("COMMIT")
        tx.end()
    finally:
        for st_ in (stage_span, tx):
            if st_ is not None:
                st_.end(sys.exc_info()[1])
        shutil.rmtree(stage, ignore_errors=True)
    # only after the commit: remove the live batches from the store (never catalog cleanup on telemetry)
    if live_files:
        with otel.span("remove live batches", **{"lake.files": len(live_files)}):
            cl = s3()
            for f in live_files:
                cl.delete_object(Bucket=config.BUCKET, Key=f.split(f"s3://{config.BUCKET}/", 1)[1])
    with otel.span("verify static keys", **{"lake.rows": n}):
        verify_day(c, day, n)
    sp.set_attributes({"lake.rows": n, "lake.files": len(paths), "lake.live_files_removed": len(live_files)})
    log(f"closed {day}: {n:,} rows in {len(paths)} files, live batches removed: {len(live_files)}, {time.time() - t:.1f}s")
    return n


def verify_day(c, day, expect):
    """lakectl verify: the static keys alone (no catalog) must return the same row count as the commit."""
    pk = [r[0] for r in c.execute("SELECT DISTINCT packet FROM sim_dict ORDER BY 1").fetchall()]
    files = [keys.day_key(day, p) for p in pk]
    got = c.execute(f"SELECT count(*) FROM read_parquet({files!r})").fetchall()[0][0]
    if got != expect:
        raise SystemExit(f"verify {day}: static keys hold {got} rows, expected {expect}")
    c.execute("UPDATE lake.ops.day_state SET state = 'verified', updated_at = now() WHERE dataset = ? AND day = ?",
              [config.DATASET, day])


def close_due(c):
    t = today()
    due = c.execute("SELECT day FROM lake.ops.day_state WHERE dataset = ? AND state = 'live' AND day < ? ORDER BY day",
                    [config.DATASET, t]).fetchall()
    for (d,) in due:
        close_day(c, d)
    if not due:
        log("no live day before", t)


# ------------------------------------------------------------------------------------------------ init
def init():
    wait_for_services()
    cl = s3()
    for _ in range(60):
        try:
            if config.BUCKET not in [b["Name"] for b in cl.list_buckets().get("Buckets", [])]:
                cl.create_bucket(Bucket=config.BUCKET)
            break
        except Exception as e:      # store still starting
            log("waiting for S3:", e)
            time.sleep(2)
    create_topics()
    c = writer()
    catalog.create(c)
    # index the catalog's per-file stats from day one (D4)
    c.execute(f"ATTACH IF NOT EXISTS '{config.WRITER_DSN}' AS pgcat (TYPE postgres)")
    c.execute("CALL postgres_execute('pgcat', 'CREATE INDEX IF NOT EXISTS ducklake_file_column_stats_tc ON ducklake_file_column_stats (table_id, column_id)')").fetchall()
    c.execute("DETACH pgcat")
    if c.execute("SELECT count(*) FROM lake.ref.channels").fetchall()[0][0] == 0:
        sim.load_dictionary(c, "d0")
        c.execute("BEGIN")
        catalog.commit_message(c, AUTHOR, f"dictionary v{sim.DICT_VERSION}: {len(sim.CHANNELS)} channels")
        c.execute("INSERT INTO lake.ref.channels SELECT * FROM d0")
        c.execute("COMMIT")
        c.execute(f"COPY (SELECT * FROM d0 ORDER BY channel_id) TO '{keys.DICT_KEY}' ({PARQUET})")
        log(f"dictionary: {len(sim.CHANNELS)} channels in {len(sim.PACKETS)} packets -> ref.channels and {keys.DICT_KEY}")
    t = today()
    first = t - dt.timedelta(days=config.HISTORY_DAYS)
    # contact plan for the history, today and the next three days (rewritten; it is a plan, not telemetry)
    c.execute("BEGIN")
    catalog.commit_message(c, AUTHOR, "contact plan")
    c.execute("DELETE FROM lake.ref.passes")
    c.execute(f"INSERT INTO lake.ref.passes {sim.passes_sql(first, config.HISTORY_DAYS + 4)}")
    c.execute("COMMIT")
    seed_runs_and_annotations(c, first, t)
    # history: every missing past day becomes a closed day, as if its replay had arrived
    have = {r[0] for r in c.execute("SELECT day FROM lake.ops.day_state WHERE dataset = ?", [config.DATASET]).fetchall()}
    for i in range(config.HISTORY_DAYS):
        d = first + dt.timedelta(days=i)
        if d not in have:
            close_day(c, d)
    close_due(c)
    log("init done:", c.execute("SELECT count(*), min(day), max(day) FROM lake.ops.day_state").fetchall())


def seed_runs_and_annotations(c, first, t):
    if c.execute("SELECT count(*) FROM lake.ref.runs").fetchall()[0][0]:
        return
    c.execute("BEGIN")
    catalog.commit_message(c, AUTHOR, "seed runs and annotations (demo)")
    c.execute(f"""INSERT INTO lake.ref.runs VALUES
      ('RUN-001', 'Instrument calibration campaign', 'campaign', TIMESTAMP '{first}' + INTERVAL 2 HOUR, TIMESTAMP '{first + dt.timedelta(days=2)}' + INTERVAL 4 HOUR, 'analyst1', 'Detector HV and count-rate stability'),
      ('RUN-002', 'Battery thermal characterisation', 'test', TIMESTAMP '{first + dt.timedelta(days=3)}', TIMESTAMP '{first + dt.timedelta(days=4)}', 'baseline', 'Watch BATT_TEMP warming episodes'),
      ('RUN-003', 'Nominal operations', 'ops', TIMESTAMP '{first + dt.timedelta(days=4)}', NULL, 'ops', 'Open-ended')""")
    c.execute(f"""INSERT INTO lake.ref.annotations
      SELECT 'ANN-' || lpad((row_number() OVER ())::VARCHAR, 3, '0'), 'PWR_BUS_V', aos, los, 'ops',
             'Over-voltage seen during ' || pass_id || ' (demo annotation)', ['power', 'review'], now()
      FROM lake.ref.passes WHERE aos < TIMESTAMP '{t}' ORDER BY aos LIMIT 3""")
    c.execute("COMMIT")


def create_topics():
    from confluent_kafka.admin import AdminClient, NewTopic
    a = AdminClient({"bootstrap.servers": config.KAFKA})
    want = [NewTopic(config.TOPIC_RT, 1, 1, config={"retention.ms": str(3 * 86400 * 1000)}),   # >= 2 h for the live edge refill
            NewTopic(config.TOPIC_DICT, 1, 1, config={"cleanup.policy": "compact"})]
    for _ in range(60):
        try:
            have = a.list_topics(timeout=5).topics
            break
        except Exception as e:
            log("waiting for Kafka:", e)
            time.sleep(2)
    new = [t for t in want if t.topic not in have]
    if new:
        for t, f in a.create_topics(new).items():
            f.result()
            log("created topic", t)


# ------------------------------------------------------------------------------------------------ ingest
def ingest():
    """Consume tlm.rt with assign() and offsets from the lake; one commit per batch holds the files and the offsets."""
    import numpy as np
    import pyarrow as pa
    from confluent_kafka import Consumer, TopicPartition
    from lakecore import frames
    wait_for_services()
    otel.setup("lakectl")
    c = writer()
    load_dict_from_lake(c)
    layouts = load_layouts()
    part = config.INGEST_PARTITION       # one writer per partition; frames are keyed by packet, so each owns its packets
    r = c.execute("SELECT max(next_offset) FROM lake.ops.kafka_offsets WHERE topic = ? AND part = ?", [config.TOPIC_RT, part]).fetchall()
    start = r[0][0] if r and r[0][0] is not None else 0
    cons = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "lakectl", "enable.auto.commit": False})
    cons.assign([TopicPartition(config.TOPIC_RT, part, start)])
    log(f"ingest partition {part} from offset {start}, batch timer {config.FLUSH_S:g} s")
    buf, first_off, last_off, t_flush, parked = [], None, None, time.time(), []
    FLUSH_S, MAX_ROWS = config.FLUSH_S, config.MAX_ROWS
    nrows = 0
    # D6: telemetry about the writer (no-ops unless OTEL_EXPORTER_OTLP_ENDPOINT is set). "received, written, parked, behind"
    on = otel.ENABLED
    a = {"messaging.destination.name": config.TOPIC_RT, "messaging.destination.partition.id": str(part)}
    m_frames = otel.counter("lake.ingest.frames_received", "{frame}", "Frames consumed from Kafka")
    m_rows_in = otel.counter("lake.ingest.rows_received", "{row}", "Samples decoded from consumed frames")
    m_parked = otel.counter("lake.ingest.frames_parked", "{frame}", "Frames held back because their layout is unknown")
    state = {"next": start, "hwm": None, "last_commit": time.time(), "parked": 0}

    def _lag():             # read by the SDK's export thread: state only, never the consumer (see below)
        return [] if state["hwm"] is None else [(max(0, state["hwm"] - state["next"]), a)]
    otel.gauge("lake.ingest.lag", _lag, "{message}", "Messages between the last committed offset and the topic end")
    otel.gauge("lake.ingest.since_commit", lambda: [(time.time() - state["last_commit"], a)], "s",
               "Seconds since this writer's last catalog commit")
    otel.gauge("lake.ingest.parked", lambda: [(state["parked"], a)], "{frame}", "Frames held for an unknown layout now")
    if on:    # D6: push the last metric interval on a normal stop (SIGTERM); a kill -9 still loses it
        import signal
        def _stop(*_):
            otel.flush()
            sys.exit(0)        # the open batch is not committed; its offsets are re-read on restart
        signal.signal(signal.SIGTERM, _stop)
    kafka_commit = os.environ.get("LAKECTL_KAFKA_COMMIT", "0") == "1"   # D6: copy offsets to Kafka, for monitoring only
    ctxs = {}
    while True:
        msgs = cons.consume(config.POLL_MAX, timeout=1.0)
        for m in msgs:
            if m.error():
                log("kafka error", m.error()); continue
            if on and len(ctxs) < 64:
                h = m.headers()
                if h:
                    tp = dict(h).get("traceparent")
                    if tp is not None and tp not in ctxs:
                        ctxs[tp] = otel.extract(h)
            d = frames.decode(m.value(), layouts)
            if d is None:                       # unknown layout: park it and reload the dictionary, never guess
                parked.append(m); m_parked.add(1, a)
                layouts = load_layouts(); load_dict_from_lake(c); continue   # new layouts may mean a new dictionary
            lay, scet, dn, eu = d
            ert = m.timestamp()[1]
            buf.append((lay.cids, scet, ert, dn, eu, lay.dict_version))
            nrows += len(dn)
            if first_off is None:
                first_off = m.offset()
            last_off = m.offset()
        if parked:
            still = []
            for m in parked:
                d = frames.decode(m.value(), layouts)
                if d is None:
                    still.append(m); continue
                lay, scet, dn, eu = d
                buf.append((lay.cids, scet, m.timestamp()[1], dn, eu, lay.dict_version)); nrows += len(dn)
            parked = still
        if on and msgs:
            m_frames.add(len(msgs), a)
            state["parked"] = len(parked)
        if on and time.time() - state.get("hwm_at", 0) >= 5:
            # The topic end, for the lag gauge, read here in the consuming thread. D6 first read it from the gauge
            # callback on the SDK's thread: librdkafka blocked that call behind consume(), which hung metric export.
            try:
                state["hwm"] = cons.get_watermark_offsets(TopicPartition(config.TOPIC_RT, part), timeout=1)[1]
            except Exception:
                pass
            state["hwm_at"] = time.time()
        if buf and (time.time() - t_flush >= FLUSH_S or nrows >= MAX_ROWS):
            n = len(buf)
            tbl = pa.table({
                "channel_id": np.concatenate([b[0] for b in buf]),
                "scet_ms": np.concatenate([np.full(len(b[0]), b[1], dtype=np.int64) for b in buf]),
                "ert_ms": np.concatenate([np.full(len(b[0]), b[2], dtype=np.int64) for b in buf]),
                "dn": np.concatenate([b[3] for b in buf]),
                "eu": pa.array(np.concatenate([b[4] for b in buf]), from_pandas=True),
                "dict_version": np.concatenate([np.full(len(b[0]), b[5], dtype=np.int16) for b in buf])})
            m_rows_in.add(tbl.num_rows, a)
            cl = list(ctxs.values())        # the batch span continues the first producer trace and links the rest
            parent = cl[0] if cl else None
            links = [otel.span_context(x) for x in cl[1:]] if cl else None
            with otel.span(f"process {config.TOPIC_RT}", kind="CONSUMER", parent=parent, links=links,
                           **{"messaging.system": "kafka", "messaging.operation.type": "process",
                              "messaging.batch.message_count": n, "lake.rows": tbl.num_rows,
                              "lake.offsets": f"{first_off}-{last_off}", **a}):
                write_live_batch(c, tbl, first_off, last_off, part)
            state["next"], state["last_commit"] = last_off + 1, time.time()
            if kafka_commit:
                cons.commit(offsets=[TopicPartition(config.TOPIC_RT, part, last_off + 1)], asynchronous=True)
            buf, first_off, nrows, t_flush, ctxs = [], None, 0, time.time(), {}
            log(f"batch: {n} frames, {tbl.num_rows} rows, offsets to {last_off}")


def load_layouts():
    """Read every layout ever published on the compacted tlm.dict topic."""
    from confluent_kafka import Consumer, TopicPartition
    from lakecore import frames
    cons = Consumer({"bootstrap.servers": config.KAFKA, "group.id": f"dict-{os.getpid()}", "enable.auto.commit": False})
    lo, hi = cons.get_watermark_offsets(TopicPartition(config.TOPIC_DICT, 0), timeout=10)
    out = {}
    if hi > lo:
        cons.assign([TopicPartition(config.TOPIC_DICT, 0, lo)])
        got = 0
        while got < hi - lo:
            for m in cons.consume(1000, timeout=2.0):
                got += 1
                if m.error() or m.value() is None or b"manifest" in m.key():
                    continue
                lay = frames.Layout.from_json(m.value())
                out[lay.layout_id] = lay
    cons.close()
    return out


_M = {}


def _m():
    if not _M:
        _M.update(rows=otel.counter("lake.ingest.rows_written", "{row}", "Samples committed to live/"),
                  files=otel.counter("lake.ingest.files_written", "{file}", "Live batch files committed"),
                  batches=otel.counter("lake.ingest.batches", "{batch}", "Live batches committed"),
                  conflicts=otel.counter("lake.catalog.commit_conflicts", "{conflict}", "Catalog commits retried"),
                  write=otel.histogram("lake.ingest.write.duration", "s", "Batch to Parquet in the store",
                                       [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30]),
                  commit=otel.histogram("lake.catalog.commit.duration", "s", "One catalog commit, retries included",
                                        [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]),
                  batch_rows=otel.histogram("lake.ingest.batch.rows", "{row}", "Samples per live batch",
                                            [1e3, 1e4, 5e4, 1e5, 2.5e5, 5e5, 1e6, 2e6]))
    return _M


def write_live_batch(c, tbl, first_off, last_off, part=0):
    M, a = _m(), {"messaging.destination.name": config.TOPIC_RT, "messaging.destination.partition.id": str(part)}
    tw = otel.Timer()
    with otel.span("write live batch", **{"lake.rows": tbl.num_rows}):
        c.register("batch_in", tbl)
        c.execute(f"""CREATE OR REPLACE TEMP TABLE batch AS
          SELECT b.channel_id::INTEGER AS channel_id, make_timestamp_ms(scet_ms) AS scet, make_timestamp_ms(ert_ms) AS ert,
                 b.dn, CASE WHEN d.type = 'FLOAT' THEN round(b.eu, 6) WHEN d.type = 'STATUS' THEN NULL ELSE b.dn::DOUBLE END AS eu,
                 0::UTINYINT AS status,
                 {sim.alarm_case('b.dn', "CASE WHEN d.type = 'FLOAT' THEN b.eu ELSE b.dn::DOUBLE END")} AS alarm,
                 0::UTINYINT AS src, b.dict_version::SMALLINT AS dict_version, now()::TIMESTAMP AS loaded_at
          FROM batch_in b JOIN sim_dict d ON d.channel_id = b.channel_id""")
        c.unregister("batch_in")
        days = [r[0] for r in c.execute("SELECT DISTINCT scet::DATE FROM batch ORDER BY 1").fetchall()]
        paths = []
        for d in days:
            bid = f"{first_off:012d}-{last_off:012d}" if part == 0 else f"p{part:03d}-{first_off:012d}-{last_off:012d}"
            if config.SOURCE:                    # offsets restart per topic, so a front door's batches carry its source
                bid = f"{config.SOURCE}-{bid}"
            k = keys.live_key(d, bid)
            c.execute(f"""COPY (SELECT * FROM batch WHERE scet >= '{d}'::TIMESTAMP AND scet < '{d}'::TIMESTAMP + INTERVAL 1 DAY
                          ORDER BY channel_id, scet) TO '{k}' ({PARQUET})""")
            paths.append((d, k))
    M["write"].record(tw(), a)
    tc = otel.Timer()
    for attempt in range(config.COMMIT_RETRIES + 1):    # parallel writers (D1) can conflict in the catalog
        t_commit = time.time()
        try:
            with otel.span("catalog commit", **{"lake.attempt": attempt + 1, "lake.files": len(paths),
                                                "db.system.name": "postgresql"}):
                c.execute("BEGIN")
                catalog.commit_message(c, AUTHOR, f"live batch {config.TOPIC_RT}[{part}] offsets {first_off}-{last_off}")
                for d, k in paths:
                    catalog.register(c, k)
                    if not c.execute("SELECT 1 FROM lake.ops.day_state WHERE dataset = ? AND day = ?", [config.DATASET, d]).fetchall():
                        set_day_state(c, d, "live", 0, 0)
                # append-only: a DELETE here made every concurrent writer's commit conflict (D1 commit storm), because
                # DuckLake refuses an insert into a table another transaction deleted from. Readers take max(next_offset).
                c.execute("INSERT INTO lake.ops.kafka_offsets VALUES (?, ?, ?, now())", [config.TOPIC_RT, part, last_off + 1])
                c.execute("COMMIT")
            log(f"commit: partition {part}, {time.time() - t_commit:.3f} s, attempt {attempt + 1}")
            M["commit"].record(tc(), a); M["rows"].add(tbl.num_rows, a); M["files"].add(len(paths), a)
            M["batches"].add(1, a); M["batch_rows"].record(tbl.num_rows, a)
            return
        except Exception as e:
            M["conflicts"].add(1, a)
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            if attempt == config.COMMIT_RETRIES:
                raise
            log(f"commit conflict: partition {part}, attempt {attempt + 1}: {str(e).splitlines()[0][:200]}")
            time.sleep(0.05 * (attempt + 1))


def status():
    c = duck.connect()
    duck.attach_reader(c)
    print(c.sql("SELECT * FROM lake.ops.day_state ORDER BY day"))
    print(c.sql("""SELECT topic, part, max(next_offset) AS next_offset, max(updated_at) AS updated_at
                   FROM lake.ops.kafka_offsets GROUP BY ALL ORDER BY ALL"""))
    print(c.sql("""SELECT count(*) AS files, sum(record_count) AS rows, round(sum(file_size_bytes) / 1e6) AS mb
                   FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL"""))


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "init":
        init()
    elif cmd == "ingest":
        ingest()
    elif cmd == "close-due":
        close_due(writer())
    elif cmd == "close-day":
        close_day(writer(), dt.date.fromisoformat(sys.argv[2]), force="--force" in sys.argv)
    elif cmd == "status":
        status()
    else:
        print(__doc__)
        sys.exit(1)


if __name__ == "__main__":
    main()
