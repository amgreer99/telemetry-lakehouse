"""Tables for docs/d1-ingest.md from results/d1 (harness rows) and results/d1/drain.jsonl.   SYNTHETIC DATA ONLY.

    python testbed/d1/summarise.py results/d1 > results/d1/summary.md
"""
import json
import os
import sys

import duckdb


def _n(x):
    return "" if x is None else f"{x:.1f}"


def main(d):
    c = duckdb.connect()
    out = []
    p = os.path.join(d, "drain.jsonl")
    if os.path.exists(p):
        rows = [json.loads(l) for l in open(p)]
        out.append("## Backlog drain\n")
        out.append("| Run | Rows | Drain s | Rows/s | CPU µs/row | Server CPU s | Bridge CPU s | Peak MB | Commits | Conflicts | Commit s p50 / max |")
        out.append("|---|---|---|---|---|---|---|---|---|---|---|")
        for r in rows:
            pk = r.get("peak_mb_total") or r.get("server_rss_mb")
            cs = (f"{r['commit_s_p50']:.3f} / {r['commit_s_max']:.3f}" if r.get("commit_s_p50") is not None else "")
            out.append(f"| {r['label']} | {r['rows']:,} | {r['drain_s']:.1f} | {r['rows_per_s']:,.0f} | "
                       f"{r.get('cpu_us_per_row', 0):.2f} | {_n(r.get('server_cpu_s'))} | {_n(r.get('bridge_cpu_s'))} | "
                       f"{pk:,.0f} | {r.get('commits', '')} | {r.get('conflicts', '')} | {cs} |"
                       if r.get("drain_s") else f"| {r['label']} | {r['rows']:,} | timed out | | | | | | | | |")
    rp = os.path.join(d, "results.parquet")
    if os.path.exists(rp):
        c.execute(f"CREATE VIEW r AS SELECT * FROM '{rp}'")
        out.append("\n## Paced runs (tiny tier, 100x)\n")
        out.append("| Stack | Scenario | Ingest rows/s | Lag p50 / max s | Realtime checks | Clean-key checks (2 runs) | Files | Snapshots (lakectl, Iceberg) or HTTP posts (Arc) | Peak RSS MB | CPU s |")
        out.append("|---|---|---|---|---|---|---|---|---|---|")
        q = """
        WITH k AS (SELECT DISTINCT stack, scenario FROM r WHERE phase NOT IN ('start'))
        SELECT k.stack, k.scenario,
          (SELECT max(value) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND metric = 'ingest_rows_per_s'),
          (SELECT max(value) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND metric = 'lag_s_p50'),
          (SELECT max(value) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND metric = 'lag_s_max'),
          (SELECT count(*) FILTER (correct) || '/' || count(*) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND phase = 'query-realtime'),
          (SELECT count(*) FILTER (correct) || '/' || count(*) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND phase = 'query'),
          (SELECT max(value) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND phase = 'stats'
             AND metric IN ('telemetry_live_files', 'data_files', 'tlm_files')),
          (SELECT max(value) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND phase = 'stats'
             AND metric IN ('snapshots', 'posts')),
          (SELECT max(value) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND metric IN ('peak_rss_mb', 'arc_rss_mb', 'connect_rss_mb')),
          (SELECT max(value) FROM r WHERE r.stack = k.stack AND r.scenario = k.scenario AND metric IN ('cpu_seconds'))
        FROM k ORDER BY 2, 1"""
        for s, sc, ing, l50, lmax, rt, aft, files, snaps, rss, cpu in c.execute(q).fetchall():
            f = lambda x, fmt="{:,.0f}": "" if x is None else fmt.format(x)
            out.append(f"| {s} | {sc} | {f(ing)} | {f(l50, '{:.0f}')} / {f(lmax, '{:.0f}')} | {rt} | "
                       f"{aft if not aft.endswith('/0') else ''} | {f(files)} | {f(snaps)} | {f(rss)} | {f(cpu, '{:.1f}')} |")
        out.append("\n### Failing realtime checks\n")
        for s, sc, qid, msg in c.execute("""SELECT stack, scenario, query, message FROM r WHERE phase = 'query-realtime'
                                            AND NOT correct ORDER BY 2, 1, 3""").fetchall():
            out.append(f"- {s} / {sc} / {qid}: {msg}")
    print("\n".join(out))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "results/d1")
