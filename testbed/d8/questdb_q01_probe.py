"""Demo D8 follow-up: why is QuestDB's Q01 (one channel, one window) slow, and does QuestDB's own schema fix it?
SYNTHETIC DATA ONLY.

Runs against a QuestDB that already holds the dense day as the questdb adapter loads it (native, daily partition):

    testbed/d8/run_d8.sh questdb-native-only     # or any run that leaves questdb-native loaded
    python testbed/d8/questdb_q01_probe.py data/dense-day-s0 > results/d8/questdb-q01-probe.json

Times, each the median of 5 warm runs after one cold run, with the answer checked against the testbed's Q01 answer:

  a) the adapter's Q01: telemetry JOIN dictionary ON channel_id, WHERE name = ... (what the round measured)
  b) the same with the channel id looked up first: WHERE channel_id = <id> (what the adapter already does for Q03)
  c) b) on a copy whose channel is a SYMBOL with an index (QuestDB's documented way to filter by series)

The copy is built with CREATE TABLE ... AS SELECT from the loaded table, already in time order. Its bytes are
reported too, because an index costs disk.
"""
import json
import statistics
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq

from lakehouse_testbed.adapters.questdb import QuestDB
from lakehouse_testbed.answers import compare

data = sys.argv[1]
P = json.load(open(f"{data}/answers/params.json"))
exp = pq.read_table(f"{data}/answers/Q01.parquet")
q = QuestDB()
cid = q._exec(f"SELECT channel_id FROM dictionary WHERE name = '{P['q01_channel']}'")["dataset"][0][0]
t0, t1 = P["q01_t0_ms"] * 1000, P["q01_t1_ms"] * 1000
win = f"scet >= cast({t0} AS timestamp) AND scet < cast({t1} AS timestamp)"
SQL = {
    "a_join": f"SELECT t.scet, t.dn, t.eu FROM telemetry t JOIN dictionary d ON t.channel_id = d.channel_id "
              f"WHERE d.name = '{P['q01_channel']}' AND t.{win.replace('scet <', 't.scet <')} ORDER BY t.scet",
    "b_id": f"SELECT scet, dn, eu FROM telemetry WHERE channel_id = {cid} AND {win} ORDER BY scet",
    "c_symbol_index": f"SELECT scet, dn, eu FROM telemetry_sym WHERE ch = '{cid}' AND {win} ORDER BY scet",
}


def run(sql):
    out = q._exec(sql)
    rows = out["dataset"]
    from lakehouse_testbed.adapters.questdb import _ts
    return pa.table({"scet": pa.array([_ts(r[0]) for r in rows], pa.timestamp("us")),
                     "dn": pa.array([r[1] for r in rows], pa.int64()),
                     "eu": pa.array([r[2] for r in rows], pa.float64())})


res = {"channel_id": cid}
q._exec("DROP TABLE IF EXISTS telemetry_sym")
t = time.time()
q._exec("CREATE TABLE telemetry_sym AS (SELECT cast(channel_id AS symbol) ch, packet, scet, ert, dn, eu FROM telemetry) "
        "TIMESTAMP(scet) PARTITION BY DAY BYPASS WAL")
q._exec("ALTER TABLE telemetry_sym ALTER COLUMN ch ADD INDEX")
res["symbol_copy_build_s"] = time.time() - t
res["symbol_copy_bytes"] = q._exec("SELECT sum(diskSize) FROM table_partitions('telemetry_sym')")["dataset"][0][0]
res["native_bytes"] = q._exec("SELECT sum(diskSize) FROM table_partitions('telemetry')")["dataset"][0][0]
for k, sql in SQL.items():
    times = []
    for i in range(6):
        s = time.time()
        r = run(sql)
        times.append(time.time() - s)
    ok, msg = compare(exp, r, ["scet"])
    res[k] = {"cold_s": times[0], "warm_median_s": statistics.median(times[1:]), "correct": ok, "check": msg}
print(json.dumps(res, indent=2))
