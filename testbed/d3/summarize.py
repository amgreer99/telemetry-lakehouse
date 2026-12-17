"""Print the D3 result JSONs as Markdown tables (the numbers in docs/d3-parallel-workers.md come from this).

    python testbed/d3/summarize.py testbed/results/d3 testbed/results/d3-pinned
"""
import glob
import json
import os
import statistics
import sys


def rows(dirs):
    for d in dirs:
        for f in sorted(glob.glob(os.path.join(d, "*.json"))):
            r = json.load(open(f))
            r["_file"] = os.path.relpath(f)
            r["_set"] = os.path.basename(os.path.normpath(d))
            yield r


def peak(r):
    v = (r.get("rss_peak_mb") or {}).values()
    return f"{max(v) / 1024:.1f}" if v else ""


def main(dirs):
    rs = list(rows(dirs))
    print("| Set | Job | Dataset | Workers × threads | Wall s | Rows/s | Conflicts | Wasted s | Correct | Peak RSS per worker GB | Host used peak GB |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for r in rs:
        if r["job"] in ("close", "close-short", "reprocess"):
            lab = r["job"] + (f" ({r['label']})" if r.get("label") else "") + (f", mem {r['memory_limit']}" if r.get("memory_limit") else "")
            print(f"| {r['_set']} | {lab} | {r['dataset']} | {r['workers']} × {r['threads']} | {r['wall_s']} | {r['rows_per_s']:,} | "
                  f"{r.get('conflicts', 0)} | {r.get('wasted_s', 0)} | {r['correct']} ({r['lake_rows']:,} rows) | {peak(r)} | {r['host_used_peak_gb']} |")
    print()
    print("| Set | Job | Workers | Strategy | Wall s | Retries | Conflicts | OK | Peak RSS per worker GB | Digest of the five tables |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for r in rs:
        if r["job"] == "dbt":
            dg = " ".join(v[1][:6] for v in r["digest"].values())
            print(f"| {r['_set']} | dbt | {r['workers']} | {r.get('strategy')} | {r['wall_s']} | {r.get('retries')} | {r.get('conflicts')} | "
                  f"{r['ok']} | {peak(r)} | {dg} |")
    print()
    print("| Set | Query | Dataset | Workers × threads | Median wall s (n) | Merge s | Correct |")
    print("|---|---|---|---|---|---|---|")
    for r in rs:
        if r["job"] == "scan":
            for q, runs in r["scans"].items():
                w = [x["wall_s"] for x in runs if "wall_s" in x and "error" not in x]
                print(f"| {r['_set']} | {q} | {r['dataset']} | {r['workers']} × {r['threads']} | {statistics.median(w) if w else 'error'} ({len(w)}) | "
                      f"{max(x.get('merge_s', 0) for x in runs)} | {all(x.get('correct') for x in runs)} |")
        if r["job"] == "trino":
            for q, runs in r["scans"].items():
                w = [x["wall_s"] for x in runs[1:]]
                print(f"| {r['_set']} | {q} | {r['dataset']} | Trino 1 node | {statistics.median(w)} ({len(w)} warm; cold {runs[0]['wall_s']}) | | "
                      f"{all(x['correct'] for x in runs)} |")
    print()
    print("| Set | Clients | Queries/s | p50 ms | p95 ms | p99 ms | Host CPU % | Errors |")
    print("|---|---|---|---|---|---|---|---|")
    for r in rs:
        if r["job"] == "q01":
            print(f"| {r['_set']} | {r['clients']} | {r['qps']} | {r['p50_ms']} | {r['p95_ms']} | {r['p99_ms']} | {r.get('host_cpu_pct_mean', '')} | {len(r['errors'])} |")


if __name__ == "__main__":
    main(sys.argv[1:] or ["testbed/results/d3", "testbed/results/d3-pinned"])
