"""Demo D7, part C (SYNTHETIC DATA ONLY): one set of files under two formats, then lakectl overwrites a key in place.

    PYTHONPATH=lake:testbed/d7 python testbed/d7/overwrite_in_place.py [--day 2026-01-03] [--hour 13]

ADR 0005: a late replay rewrites each affected day x packet file **at the same static key** and re-registers it in
DuckLake. When the same files are also registered in Iceberg (register_iceberg.py), nothing tells Iceberg. This:

  1. reads Q01-Q10 through DuckLake (DuckDB), Iceberg (DuckDB iceberg extension, Trino) and DataFusion: all correct;
  2. sends one hour of that day again through the stack's own path (TelemetryLakehouse.ingest_file -> lakectl
     close-day with a window), which rewrites the day's ten packet files at their keys;
  3. reads again through every path (the open sessions, then new ones and a restarted Trino) and records what each\n     returns or raises;
  4. re-registers the day in Iceberg (one transaction: drop the day's entries, add the same keys) and reads again.

The replayed hour carries the same values as the original, so a correct answer is unchanged; only file bytes,
sizes and loaded_at change. One JSON line per event.
"""
import argparse
import datetime as dt
import glob
import json
import os
import time

import pyarrow as pa
import pyarrow.parquet as pq

import common
import d7_adapters as A
from lakehouse_testbed import answers

ap = argparse.ArgumentParser()
ap.add_argument("--data", default="data/week-s0")
ap.add_argument("--day", default="2026-01-03")
ap.add_argument("--hour", type=int, default=13)
a = ap.parse_args()
P = answers.load_params(a.data)
IDX = json.load(open(os.path.join(a.data, "answers", "index.json")))["queries"]


def log(**kw):
    print(json.dumps(kw, default=str), flush=True)


def check(label, adapters):
    for ad in adapters:
        ok, bad = 0, {}
        for q in sorted(IDX):
            try:
                r = ad.run(q, P)
                good, msg = answers.compare(answers.expected(a.data, q), r, IDX[q]["keys"])
            except Exception as e:  # noqa: BLE001
                good, msg = False, f"error: {type(e).__name__}: {str(e)[:240]}"
            ok += good
            if not good:
                bad[q] = msg
        log(event="check", phase=label, engine=ad.name, passed=ok, of=len(IDX), failures=bad)


def readers():
    import testbed_adapter
    return [testbed_adapter.TelemetryLakehouse(read="catalog", threads=4), A.IcebergDuckDB(threads=4),
            A.TrinoIceberg(), A.DataFusionDuckLake(threads=4)]


def sizes(day):
    """Iceberg's recorded size vs the object's size now, for the day's files."""
    t = common.catalog(read=True).load_table("tlm.telemetry")
    import pyarrow.fs as fs
    s3 = fs.S3FileSystem(endpoint_override=common.S3_WRITE, access_key=common.S3_KEY, secret_key=common.S3_SECRET,
                         region="us-east-1", scheme="http")
    out = []
    for x in t.scan().plan_files():
        p = x.file.file_path
        if f"day={day}/" in p:
            out.append((p.rsplit("/", 2)[1], int(x.file.file_size_in_bytes), s3.get_file_info(p[5:]).size,
                        int(x.file.record_count)))
    return sorted(out)


rs = readers()
for r in rs:
    r.connect()
check("before", rs)
before = sizes(a.day)

# 2. the late hour through lakectl's close-day (rewrites the day's files at their static keys)
import testbed_adapter  # noqa: E402
w = testbed_adapter.TelemetryLakehouse(read="catalog", threads=4)
day0 = dt.datetime.fromisoformat(a.day).replace(tzinfo=dt.timezone.utc)
h0 = int((day0 + dt.timedelta(hours=a.hour)).timestamp() * 1000)
h1 = h0 + 3_600_000
src = glob.glob(os.path.join(a.data, "telemetry", f"date={a.day}", "*.parquet"))
t = pa.concat_tables([pq.read_table(f) for f in src])
ms = t.column("scet").cast(pa.int64()).to_numpy()
t = t.filter(pa.array((ms >= h0) & (ms < h1)))
t = t.set_column(t.schema.get_field_index("ert"), "ert",
                 pa.array(t.column("ert").cast(pa.int64()).to_numpy() + 3_600_000, pa.int64()).cast(t.schema.field("ert").type))
path = f"/tmp/d7-late-{a.day}-{a.hour:02d}.parquet"
pq.write_table(t, path)
meta = dict(kind="replay", t0_ms=h0, t1_ms=h1, closes_interval=True, rows=t.num_rows)
tt = time.perf_counter()
w.ingest_file(path, meta)
log(event="lakectl_late_hour", day=a.day, hour=a.hour, rows=t.num_rows, s=round(time.perf_counter() - tt, 2))
after = sizes(a.day)
log(event="sizes", same_path=sum(1 for b, x in zip(before, after) if b[0] == x[0]),
    iceberg_size_matches_object=sum(1 for x in after if x[1] == x[2]), files=len(after),
    example=after[0] if after else None)

# 3. read again: fresh readers (no cached footers) and the long-lived ones from step 1
check("after-overwrite, same sessions", rs)
for r in rs:
    r.close()
# a new Trino server too, so no footer or metadata cache from step 1 survives
import subprocess  # noqa: E402
subprocess.run(["docker", "restart", "d7-trino"], check=True, capture_output=True)
for _ in range(90):
    if subprocess.run(["docker", "exec", "d7-trino", "trino", "--execute", "SELECT 1"], capture_output=True).returncode == 0:
        break
    time.sleep(2)
rs = readers()
for r in rs:
    r.connect()
check("after-overwrite, new sessions", rs)

# 4. re-register the day in Iceberg in one commit
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan  # noqa: E402
cat = common.catalog()
tbl = cat.load_table("tlm.telemetry")
keys = sorted({x.file.file_path for x in tbl.scan().plan_files() if f"day={a.day}/" in x.file.file_path})
tt = time.perf_counter()
with tbl.transaction() as tx:
    tx.delete(And(GreaterThanOrEqual("scet", f"{a.day}T00:00:00"),
                  LessThan("scet", (day0 + dt.timedelta(days=1)).strftime("%Y-%m-%dT00:00:00"))))
    tx.add_files(keys)
log(event="iceberg_reregister_day", files=len(keys), s=round(time.perf_counter() - tt, 3))
log(event="sizes", iceberg_size_matches_object=sum(1 for x in sizes(a.day) if x[1] == x[2]), files=len(keys))
for r in rs:
    r.close()
rs = readers()
for r in rs:
    r.connect()
check("after-reregister", rs)
for r in rs:
    r.close()
