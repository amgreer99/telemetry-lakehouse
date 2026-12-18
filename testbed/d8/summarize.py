"""Demo D8 (database or files): one side-by-side table from results/d8.   SYNTHETIC DATA ONLY.

    python testbed/d8/summarize.py [results/d8] [data/dense-day-s0]  > results/d8/d8-summary.md

Per stack: telemetry bytes on disk, load time, checks, Q01 and Q03 (cold run and warm median), the sum of the ten
warm medians, the client's peak RSS and, for servers, their memory and CPU from the container. Timings only for
correct results (the testbed's "correct before fast").
"""
import json
import os
import statistics
import sys

import pyarrow.parquet as pq

out = sys.argv[1] if len(sys.argv) > 1 else "results/d8"
data = sys.argv[2] if len(sys.argv) > 2 else "data/dense-day-s0"
rows = pq.read_table(os.path.join(out, "results.parquet")).to_pylist()
manifest = json.load(open(os.path.join(data, "manifest.json")))
testbed_bytes = sum(f["bytes"] for f in manifest["files"] if f["path"].startswith("telemetry/"))

FORMAT = {
    "duckdb-parquet": "testbed Parquet, 1 file (zstd, 643 row groups, one per channel)",
    "lakehouse-catalog": "our layout: day x packet Parquet (zstd), DuckLake catalog",
    "lakehouse-keys": "our layout: day x packet Parquet (zstd), static keys",
    "questdb-native": "QuestDB native columns, daily partition",
    "questdb-parquet": "QuestDB Parquet partitions (hourly, LZ4_RAW)",
    "questdb-parquet-zstd": "QuestDB Parquet partitions (hourly, ZSTD)",
    "iotdb": "IoTDB TsFile",
}


def fmt_s(v):
    if v is None:
        return ""
    return f"{v * 1000:.1f} ms" if v < 1 else f"{v:.2f} s"


def mb(v):
    return "" if v is None else f"{v / 1e6:,.1f}"


stacks = []
for r in rows:
    if r["stack"] not in stacks:
        stacks.append(r["stack"])

print("| stack | stored as | telemetry MB on disk | load | load rows/s | checks | Q01 cold | Q01 warm | Q03 cold | "
      "Q03 warm | ten queries, warm | client peak RSS MB | server RSS MB after | server memory peak MB | "
      "server CPU s |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for s in stacks:
    rs = [r for r in rows if r["stack"] == s]
    m = {r["metric"]: r["value"] for r in rs if r["metric"]}
    load = next((r["seconds"] for r in rs if r["phase"] == "load"), None)
    q = [r for r in rs if r["phase"] == "query"]
    ok = sum(1 for r in q if r["correct"])
    bad = {r["query"] for r in q if not r["correct"]}

    def cold(qid):
        v = [r["seconds"] for r in q if r["query"] == qid and r["cold"] and r["correct"]]
        return v[0] if v and qid not in bad else None

    def warm(qid):
        v = [r["seconds"] for r in q if r["query"] == qid and not r["cold"] and r["correct"]]
        return statistics.median(v) if v and qid not in bad else None

    ten = [warm(f"Q{i:02d}") for i in range(1, 11)]
    if s == "duckdb-parquet":
        b = testbed_bytes
    elif s.startswith("lakehouse"):
        b = m.get("telemetry_closed_bytes")
    else:
        b = m.get("data_bytes")
    print(f"| {s} | {FORMAT.get(s, '')} | {mb(b)} | {fmt_s(load)} | "
          f"{'' if not m.get('load_rows_per_s') or s in ('duckdb-parquet', 'lakehouse-keys') else f'{m['load_rows_per_s']:,.0f}'} | "
          f"{ok}/{len(q)} | {fmt_s(cold('Q01'))} | {fmt_s(warm('Q01'))} | {fmt_s(cold('Q03'))} | {fmt_s(warm('Q03'))} | "
          f"{fmt_s(sum(ten)) if all(v is not None for v in ten) else ''} | {m.get('peak_rss_mb', 0):,.0f} | "
          f"{'' if m.get('server_rss_mb') is None else f'{m['server_rss_mb']:,.0f}'} | "
          f"{'' if m.get('server_mem_peak_mb') is None else f'{m['server_mem_peak_mb']:,.0f}'} | "
          f"{'' if m.get('server_cpu_s') is None else f'{m['server_cpu_s']:,.0f}'} |")

print()
print(f"Testbed file: {testbed_bytes / 1e6:,.1f} MB for {manifest['rows']:,} rows. duckdb-parquet and lakehouse-keys "
      "have no load of their own (files read in place; the keys path reuses the catalog stack's close-day), so their "
      "load column is the adapter's setup only. Server columns are the container's cgroup: RSS is anonymous memory "
      "after the last query, the peak also counts page cache, CPU covers load and queries.")
