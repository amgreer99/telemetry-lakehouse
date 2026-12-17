"""D3 reference point: Trino (single node, Hive connector, file metastore) on the lake's closed days. SYNTHETIC DATA ONLY.

Trino reads the same static keys DuckDB readers use, through the same Apache front door, as a Hive-partitioned
external table (day=/packet= directories are already Hive style). Nothing is written to telemetry: the dictionary
copy and Trino's metastore live under s3://lake/d3-trino/. Q05 and Q09 are checked against the testbed answer key
before any time is reported.

    testbed/d3/trino.sh up            # container on the stack's network, config from testbed/d3/trino/
    PYTHONPATH=lake python testbed/d3/trino_ref.py --data ../data/month-s0 --out testbed/results/d3
"""
import argparse
import datetime as dt
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "lake"))

SETUP = [
    "CREATE SCHEMA IF NOT EXISTS lake.d3 WITH (location = 's3://lake/d3-trino/schema/')",
    "DROP TABLE IF EXISTS lake.d3.telemetry",
    """CREATE TABLE lake.d3.telemetry (channel_id INTEGER, scet TIMESTAMP(6), dn BIGINT, eu DOUBLE, day VARCHAR, packet VARCHAR)
       WITH (external_location = 's3://lake/flight/telemetry/flight/', format = 'PARQUET', partitioned_by = ARRAY['day', 'packet'])""",
    "CALL lake.system.sync_partition_metadata('d3', 'telemetry', 'FULL')",
    "DROP TABLE IF EXISTS lake.d3.dictionary",
    """CREATE TABLE lake.d3.dictionary (channel_id INTEGER, name VARCHAR, type VARCHAR, state_alarm ARRAY(INTEGER),
       warn_lo DOUBLE, warn_hi DOUBLE, crit_lo DOUBLE, crit_hi DOUBLE)
       WITH (external_location = 's3://lake/d3-trino/dictionary/', format = 'PARQUET')""",
]

Q = {
    "Q05": """WITH a AS (
  SELECT d.name,
         CASE WHEN d.type = 'STATUS' THEN coalesce(element_at(d.state_alarm, CAST(t.dn + 1 AS INTEGER)), 0)
              WHEN t.eu >= d.crit_hi OR t.eu <= d.crit_lo THEN 2
              WHEN t.eu >= d.warn_hi OR t.eu <= d.warn_lo THEN 1 ELSE 0 END AS alarm
  FROM lake.d3.telemetry t JOIN lake.d3.dictionary d ON t.channel_id = d.channel_id)
SELECT name, count_if(alarm = 1) AS n_warn, count_if(alarm = 2) AS n_crit
FROM a GROUP BY name HAVING count_if(alarm = 1) + count_if(alarm = 2) > 0 ORDER BY name""",
    "Q09": """SELECT CAST(t.scet AS DATE) AS date, d.name, count(*) AS n, min(t.eu) AS min_eu, max(t.eu) AS max_eu,
       avg(t.eu) AS mean_eu
FROM lake.d3.telemetry t JOIN lake.d3.dictionary d ON t.channel_id = d.channel_id
WHERE d.type = 'FLOAT' GROUP BY 1, 2 ORDER BY 1, 2""",
}


def upload_dictionary(data_dir):
    """The testbed dictionary as Parquet Trino reads without unsigned types, under d3-trino/ (not a telemetry key)."""
    import duckdb
    from lakectl.__main__ import s3
    tmp = "/tmp/d3-trino-dictionary.parquet"
    duckdb.sql(f"""COPY (SELECT channel_id, name, type, state_alarm::INTEGER[] AS state_alarm, warn_lo, warn_hi, crit_lo, crit_hi
                FROM read_parquet('{os.path.abspath(data_dir)}/dictionary.parquet') WHERE dict_version = 1)
                TO '{tmp}' (FORMAT parquet)""")
    s3().upload_file(tmp, "lake", "d3-trino/dictionary/dictionary.parquet")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8090)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--label", default="trino-1node")
    ap.add_argument("--out", default="testbed/results/d3")
    a = ap.parse_args()
    import pyarrow as pa
    import trino
    from lakehouse_testbed import answers
    from lakehouse_testbed.workload import QUERIES
    upload_dictionary(a.data)
    conn = trino.dbapi.connect(host=a.host, port=a.port, user="d3", catalog="lake", schema="d3")
    cur = conn.cursor()
    t = time.time()
    for s in SETUP:
        cur.execute(s)
        cur.fetchall()
    setup_s = time.time() - t
    cur.execute("SELECT count(*) FROM lake.d3.telemetry")
    nrows = cur.fetchall()[0][0]
    out = dict(job="trino", label=a.label, dataset=os.path.basename(os.path.abspath(a.data)), rows_seen=nrows,
               setup_s=round(setup_s, 2), synthetic=True, scans={},
               started=dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"))
    for qid, sql in Q.items():
        q = next(x for x in QUERIES if x.id == qid)
        runs = []
        for rep in range(a.repeats + 1):      # first run cold (JIT, footers), then warm
            ts = time.time()
            cur.execute(sql)
            rows = cur.fetchall()
            el = time.time() - ts
            names = [d[0] for d in cur.description]
            tbl = pa.table({n: [r[i] for r in rows] for i, n in enumerate(names)})
            ok, msg = answers.compare(answers.expected(a.data, qid), tbl, q.keys)
            runs.append(dict(rep=rep, wall_s=round(el, 3), correct=ok, check=msg))
        out["scans"][qid] = runs
        print(qid, [(r["wall_s"], r["correct"]) for r in runs], runs[-1]["check"])
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, f"trino-{out['dataset']}-{a.label}.json"), "w") as f:
        json.dump(out, f, indent=1)


if __name__ == "__main__":
    main()
