"""Demo D7, part B (SYNTHETIC DATA ONLY): duplicates, replay and late corrections in DuckLake and in Iceberg.

    python testbed/d7/replay.py --arm ducklake-append --data data/day-s0 --replay data/day-s0-replay-messy \
        --out results/d7-replay [--profile messy] [--late-hour 13]

One arm = one table format and one way of writing, on its own scratch table (never the lake's telemetry tables):

| arm                    | realtime minute batches                        | replay closes the day                       |
|------------------------|------------------------------------------------|---------------------------------------------|
| ducklake-append        | INSERT, as lakectl ingest does today           | one transaction: DELETE day + INSERT replay |
| ducklake-merge         | MERGE INTO ... WHEN NOT MATCHED INSERT         | the same                                    |
| iceberg-append         | PyIceberg append                               | PyIceberg overwrite(filter = day) (CoW)     |
| iceberg-upsert         | PyIceberg upsert, insert-only, on keys         | the same                                    |
| iceberg-append-merge   | PyIceberg append                               | Trino MERGE INTO on (channel_id, scet)      |

Every arm deduplicates nothing inside a batch except where the write path demands it (MERGE and upsert refuse a
source with repeated keys, so those arms keep the first arrival of each (channel_id, scet) in the batch).

Phases, each followed by the testbed's ten queries checked against the right answer key:
  1. realtime: the profile's realtime delivery in 60 s arrival batches (lakectl's batch timer), one commit each.
     Checked against answers/realtime/<profile> (duplicates must count once, lost frames are absent).
  2. close: the replay file closes the day. Checked against the clean answer key.
  3. late: the same replay's rows for one hour arrive again as a late correction (same values, later ert) and are
     applied with the format's own row-level path (DuckLake DELETE+INSERT; Iceberg overwrite(filter); or Trino
     MERGE). Checked against the clean key. Also measured: what a reader that opens the table's data files directly
     (a key reader, or any engine that ignores delete files) sees for that hour.

DuckLake scratch catalog: PostgreSQL database ducklake_d7, data under s3://lake/d7-scratch/ (one catalog per prefix,
lake-contract rule 8), DATA_INLINING_ROW_LIMIT 0 as for telemetry (rule 5). Iceberg scratch: namespace rt in the
iceberg_d7 SQL catalog, data under s3://lake/iceberg-d7/rt/. One JSON line per event on stdout and in <out>/<arm>.jsonl.
"""
import argparse
import datetime as dt
import json
import os
import statistics
import sys
import time

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
from lakehouse_testbed import answers  # noqa: E402
from lakehouse_testbed.adapters.duckdb_parquet import DICTIONARY_VIEW, render, sql_text  # noqa: E402
from lakehouse_testbed.generate import load_manifest  # noqa: E402
from lakehouse_testbed.model import Spacecraft  # noqa: E402
from lakehouse_testbed.scale import Scale  # noqa: E402
from lakehouse_testbed import stream  # noqa: E402

TS = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema([("channel_id", pa.int32()), ("packet", pa.int32()), ("scet", TS), ("ert", TS), ("dn", pa.int64()),
                    ("eu", pa.float64())])
DL_DB = "ducklake_d7"
DL_DATA = "s3://lake/d7-scratch/ducklake/"


def ms_iso(ms):
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).isoformat()


def norm(t):
    """Testbed table -> the scratch schema (us timestamps, packet widened)."""
    return pa.table({f.name: t.column(f.name).cast(f.type) for f in SCHEMA}, schema=SCHEMA)


def first_arrival(t):
    """Keep the first arrival of each (channel_id, scet) within one batch (what MERGE and upsert require)."""
    cid = t.column("channel_id").to_numpy().astype(np.int64)
    sc = t.column("scet").cast(pa.int64()).to_numpy()
    _, first = np.unique((cid << 42) + sc, return_index=True)
    return t.take(np.sort(first)) if len(first) < t.num_rows else t


class Log:
    def __init__(self, path):
        self.f = open(path, "w")

    def __call__(self, **kw):
        line = json.dumps(kw, default=str)
        print(line, flush=True)
        self.f.write(line + "\n")
        self.f.flush()


# ------------------------------------------------------------------------------------------------ formats
class DuckLakeArm:
    def __init__(self, merge):
        self.merge = merge
        if not common.psql(f"SELECT 1 FROM pg_database WHERE datname = '{DL_DB}'", "postgres"):
            common.psql(f"CREATE DATABASE {DL_DB} OWNER lake_writer", "postgres")
        self.c = duckdb.connect()
        self.c.execute("SET TimeZone = 'UTC'; LOAD ducklake; LOAD postgres_scanner; LOAD httpfs")
        common.duck_s3(self.c, common.S3_WRITE)
        self.c.execute(f"ATTACH 'ducklake:postgres:dbname={DL_DB} host=127.0.0.1 port=5433 user=lake_writer "
                       f"password=writer-demo' AS s (DATA_PATH '{DL_DATA}', DATA_INLINING_ROW_LIMIT 0)")
        self.c.execute("DROP TABLE IF EXISTS s.main.rt")
        self.c.execute("CREATE TABLE s.main.rt (channel_id INTEGER, packet INTEGER, scet TIMESTAMPTZ, ert TIMESTAMPTZ, "
                       "dn BIGINT, eu DOUBLE)")
        self.meta = "__ducklake_metadata_s"
        self.tid = self.c.execute(f"SELECT table_id FROM {self.meta}.ducklake_table WHERE table_name = 'rt' "
                                  "AND end_snapshot IS NULL").fetchall()[0][0]

    def realtime(self, batch):
        self.c.register("b", batch)
        if self.merge:
            self.c.execute("MERGE INTO s.main.rt t USING b ON t.channel_id = b.channel_id AND t.scet = b.scet "
                           "WHEN NOT MATCHED THEN INSERT *")
        else:
            self.c.execute("INSERT INTO s.main.rt SELECT * FROM b")
        self.c.unregister("b")

    def replace(self, rows, t0_ms, t1_ms):
        """One transaction: drop everything in [t0, t1), insert the replay rows."""
        self.c.register("r", rows)
        self.c.execute("BEGIN")
        self.c.execute(f"DELETE FROM s.main.rt WHERE scet >= '{ms_iso(t0_ms)}' AND scet < '{ms_iso(t1_ms)}'")
        self.c.execute("INSERT INTO s.main.rt SELECT * FROM r ORDER BY channel_id, scet")
        self.c.execute("COMMIT")
        self.c.unregister("r")

    close = replace
    late = replace

    def reader(self, con):
        con.execute(f"ATTACH 'ducklake:postgres:dbname={DL_DB} host=127.0.0.1 port=5433 user=lake_writer "
                    f"password=writer-demo' AS rs (READ_ONLY)")
        con.execute("CREATE OR REPLACE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu FROM rs.main.rt")

    def files(self):
        """(data file paths, delete file count, data files, snapshots) for the current snapshot."""
        m = self.meta
        paths = [r[0] for r in self.c.execute(f"""SELECT CASE WHEN f.path_is_relative THEN '{DL_DATA}main/rt/' || f.path
                 ELSE f.path END FROM {m}.ducklake_data_file f WHERE f.table_id = {self.tid} AND f.end_snapshot IS NULL""").fetchall()]
        dels = self.c.execute(f"SELECT count(*) FROM {m}.ducklake_delete_file WHERE table_id = {self.tid} "
                              "AND end_snapshot IS NULL").fetchall()[0][0]
        snaps = self.c.execute(f"SELECT count(*) FROM {m}.ducklake_snapshot").fetchall()[0][0]
        return paths, int(dels), int(snaps)


class IcebergArm:
    def __init__(self, mode):
        from pyiceberg.partitioning import PartitionField, PartitionSpec
        from pyiceberg.schema import Schema
        from pyiceberg.transforms import DayTransform
        from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, TimestamptzType
        self.mode = mode
        common.psql(f"SELECT 1", "postgres")
        self.cat = common.catalog()
        self.cat.create_namespace_if_not_exists("rt")
        self.name = "rt.rt_" + mode.replace("-", "_")
        if self.cat.table_exists(self.name):
            self.cat.purge_table(self.name)          # scratch table under rt/, never the lake's telemetry
        schema = Schema(NestedField(1, "channel_id", IntegerType(), required=False),
                        NestedField(2, "packet", IntegerType(), required=False),
                        NestedField(3, "scet", TimestamptzType(), required=False),
                        NestedField(4, "ert", TimestamptzType(), required=False),
                        NestedField(5, "dn", LongType(), required=False), NestedField(6, "eu", DoubleType(), required=False),
                        identifier_field_ids=[])
        spec = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name="scet_day"))
        self.tbl = self.cat.create_table(self.name, schema=schema, partition_spec=spec,
                                         properties={"commit.manifest.target-size-bytes": str(256 * 1024),
                                                     "format-version": "2", "write.delete.mode": "merge-on-read",
                                                     "write.update.mode": "merge-on-read",
                                                     "write.merge.mode": "merge-on-read"})
        self.trino = None

    def realtime(self, batch):
        if self.mode == "upsert":
            self.tbl.upsert(batch, join_cols=["channel_id", "scet"], when_matched_update_all=False,
                            when_not_matched_insert_all=True)
        else:
            self.tbl.append(batch)

    def _overwrite(self, rows, t0_ms, t1_ms):
        from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan
        self.tbl.overwrite(rows, overwrite_filter=And(GreaterThanOrEqual("scet", ms_iso(t0_ms)),
                                                       LessThan("scet", ms_iso(t1_ms))))

    def _trino(self):
        if self.trino is None:
            import trino
            self.trino = trino.dbapi.connect(host="127.0.0.1", port=8091, user="d7", catalog="icew", schema="rt")
        return self.trino

    def _merge(self, rows, t0_ms, t1_ms):
        """Trino MERGE INTO from a staging table: matched -> update, not matched -> insert (merge-on-read)."""
        stage = self.name + "_stage"
        if self.cat.table_exists(stage):
            self.cat.purge_table(stage)
        st = self.cat.create_table(stage, schema=self.tbl.schema())
        t = time.perf_counter()
        st.append(rows)
        self.stage_s = time.perf_counter() - t
        cur = self._trino().cursor()
        tn, sn = self.name.split(".")[1], stage.split(".")[1]
        cur.execute(f"""MERGE INTO {tn} t USING {sn} s ON t.channel_id = s.channel_id AND t.scet = s.scet
                        WHEN MATCHED THEN UPDATE SET ert = s.ert, dn = s.dn, eu = s.eu, packet = s.packet
                        WHEN NOT MATCHED THEN INSERT VALUES (s.channel_id, s.packet, s.scet, s.ert, s.dn, s.eu)""")
        cur.fetchall()
        self.tbl = self.cat.load_table(self.name)

    def close(self, rows, t0_ms, t1_ms):
        (self._merge if self.mode == "append-merge" else self._overwrite)(rows, t0_ms, t1_ms)

    late = close

    def reader(self, con):
        con.execute("LOAD avro; LOAD iceberg")
        common.duck_s3(con, common.S3_WRITE)
        self.tbl = self.cat.load_table(self.name)
        con.execute(f"CREATE OR REPLACE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu "
                    f"FROM iceberg_scan('{self.tbl.metadata_location}')")

    def files(self):
        self.tbl = self.cat.load_table(self.name)
        tasks = list(self.tbl.scan().plan_files())
        dels = {d.file_path for x in tasks for d in x.delete_files}
        return [x.file.file_path for x in tasks], len(dels), len(self.tbl.metadata.snapshots)


# ------------------------------------------------------------------------------------------------ checks
def check(arm, data_dir, expect, log, phase):
    """The ten queries through DuckDB on the arm's table (DuckLake attach or Iceberg iceberg_scan), against a key."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'; LOAD httpfs; LOAD ducklake; LOAD postgres_scanner")
    common.duck_s3(con, common.S3_WRITE)
    arm.reader(con)
    con.execute("CREATE OR REPLACE VIEW dictionary AS " + DICTIONARY_VIEW.format(path=os.path.join(data_dir, "dictionary.parquet")))
    con.execute(f"CREATE OR REPLACE VIEW contact_plan AS SELECT * FROM read_parquet('{data_dir}/contact_plan.parquet')")
    kdir = answers.expect_dir(data_dir, expect)
    idx = json.load(open(os.path.join(data_dir, "answers", "index.json")))["queries"]
    params = answers.load_params(data_dir)
    ok, bad = 0, {}
    for q in sorted(idx):
        try:
            r = con.sql(render(sql_text(q), params)).to_arrow_table()
            good, msg = answers.compare(pq.read_table(os.path.join(kdir, f"{q}.parquet")), r, idx[q]["keys"])
        except Exception as e:  # noqa: BLE001
            good, msg = False, f"error: {str(e)[:200]}"
        ok += good
        if not good:
            bad[q] = msg
    n, distinct = con.execute("SELECT count(*), count(DISTINCT (channel_id, scet)) FROM telemetry").fetchall()[0]
    log(event="check", phase=phase, expect=expect or "clean", passed=ok, of=len(idx), failures=bad, rows=n,
        duplicate_rows=n - distinct)
    con.close()


def raw_view(arm, t0_ms, t1_ms, log, phase):
    """What a reader that opens the current data files directly sees in [t0, t1), against what the format returns."""
    paths, dels, snaps = arm.files()
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'; LOAD httpfs; LOAD ducklake; LOAD postgres_scanner")
    common.duck_s3(con, common.S3_WRITE)
    raw = con.execute(f"SELECT count(*) FROM read_parquet({paths!r}) WHERE scet >= '{ms_iso(t0_ms)}' "
                      f"AND scet < '{ms_iso(t1_ms)}'").fetchall()[0][0]
    arm.reader(con)
    fmt = con.execute(f"SELECT count(*) FROM telemetry WHERE scet >= '{ms_iso(t0_ms)}' AND scet < '{ms_iso(t1_ms)}'").fetchall()[0][0]
    log(event="raw_view", phase=phase, data_files=len(paths), delete_files=dels, snapshots=snaps,
        rows_format=fmt, rows_data_files_only=raw)


# ------------------------------------------------------------------------------------------------ main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arm", required=True, choices=["ducklake-append", "ducklake-merge", "iceberg-append",
                                                     "iceberg-upsert", "iceberg-append-merge"])
    ap.add_argument("--data", default="data/day-s0")
    ap.add_argument("--replay", default="data/day-s0-replay-messy")
    ap.add_argument("--profile", default="messy")
    ap.add_argument("--out", default="results/d7-replay")
    ap.add_argument("--late-hour", type=int, default=13)
    ap.add_argument("--max-batches", type=int, default=0, help="stop the realtime phase early (0 = whole day)")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    log = Log(os.path.join(a.out, f"{a.arm}.jsonl"))
    data = os.path.abspath(a.data)
    man = load_manifest(data)
    sc = Spacecraft(Scale.from_dict(man["scale"]))
    arm = DuckLakeArm(merge=a.arm == "ducklake-merge") if a.arm.startswith("ducklake") else \
        IcebergArm(a.arm.removeprefix("iceberg-"))
    dedup_batch = a.arm in ("ducklake-merge", "iceberg-upsert")
    log(event="start", arm=a.arm, profile=a.profile, data=a.data, rows=man["rows"])

    # 1. realtime
    times, rows_in, rows_sent = [], 0, 0
    t_all = time.perf_counter()
    for i, ch in enumerate(stream.deliveries(sc, a.profile, step_ms=60_000)):
        b = norm(ch.table())
        rows_sent += b.num_rows
        if dedup_batch:
            b = first_arrival(b)
        rows_in += b.num_rows
        t = time.perf_counter()
        arm.realtime(b)
        times.append(time.perf_counter() - t)
        if i % 10 == 0:
            log(event="progress", batch=i, commit_s=round(times[-1], 4))
        if a.max_batches and i + 1 >= a.max_batches:
            break
    q = statistics.quantiles(times, n=20)
    log(event="realtime", batches=len(times), rows_delivered=rows_sent, rows_written=rows_in,
        wall_s=round(time.perf_counter() - t_all, 2), commit_s_total=round(sum(times), 2),
        commit_s_p50=round(statistics.median(times), 4), commit_s_p95=round(q[18], 4), commit_s_max=round(max(times), 4),
        commit_s_first_60=round(statistics.median(times[:60]), 4), commit_s_last_60=round(statistics.median(times[-60:]), 4))
    paths, dels, snaps = arm.files()
    log(event="state", phase="realtime", data_files=len(paths), delete_files=dels, snapshots=snaps)
    if not a.max_batches:
        check(arm, data, f"realtime:{a.profile}", log, "realtime")

    # 2. replay closes the day
    rp = json.load(open(os.path.join(a.replay, "replay-index.json")))
    for m in rp:
        rows = norm(pq.read_table(os.path.join(a.replay, m["path"])))
        t = time.perf_counter()
        arm.close(rows, m["t0_ms"], m["t1_ms"])
        log(event="close", t0=ms_iso(m["t0_ms"]), rows=rows.num_rows, commit_s=round(time.perf_counter() - t, 3),
            stage_s=round(getattr(arm, "stage_s", 0.0), 3))
    paths, dels, snaps = arm.files()
    log(event="state", phase="close", data_files=len(paths), delete_files=dels, snapshots=snaps)
    if not a.max_batches:
        check(arm, data, None, log, "close")

    # 3. a late correction of one hour, applied with the format's row-level path
    m = rp[0]
    h0 = m["t0_ms"] + a.late_hour * 3_600_000
    h1 = h0 + 3_600_000
    rows = norm(pq.read_table(os.path.join(a.replay, m["path"])))
    sc_ms = rows.column("scet").cast(pa.int64()).to_numpy() // 1000
    rows = rows.filter(pa.array((sc_ms >= h0) & (sc_ms < h1)))
    ert = pa.array(rows.column("ert").cast(pa.int64()).to_numpy() + 3_600_000_000, pa.int64()).cast(TS)
    rows = rows.set_column(3, "ert", ert)
    t = time.perf_counter()
    arm.late(rows, h0, h1)
    log(event="late", t0=ms_iso(h0), rows=rows.num_rows, commit_s=round(time.perf_counter() - t, 3),
        stage_s=round(getattr(arm, "stage_s", 0.0), 3))
    raw_view(arm, h0, h1, log, "late")
    if not a.max_batches:
        check(arm, data, None, log, "late")


if __name__ == "__main__":
    main()
