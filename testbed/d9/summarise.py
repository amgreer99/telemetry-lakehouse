"""Tables for docs/d9-brokers.md from results/d9/{rounds,backlog,idle}.jsonl.   SYNTHETIC DATA ONLY.
    python testbed/d9/summarise.py results/d9 > results/d9/summary.md
The first Kafka 100x rounds (labels without -probefix) had a probe that waited for 1,000 messages or 200 ms; their
latency is left out, and the -probefix rows replace them.
"""
import json
import os
import sys

PG = "telemetry-lakehouse-postgres-1"
SUPERSEDED = {"kafka-clean-100x", "kafka-duplicates-100x"}


def rows(path):
    if not os.path.exists(path):
        return []
    return [json.loads(l) for l in open(path) if l.strip()]


def f(v, nd=0):
    if v is None:
        return ""
    if isinstance(v, (int, float)):
        return f"{v:,.{nd}f}"
    return str(v)


def broker_res(res):
    return res.get("d9-broker") or res.get("telemetry-lakehouse-kafka-1") or {}


def main(d):
    R = rows(os.path.join(d, "rounds.jsonl"))
    B = rows(os.path.join(d, "backlog.jsonl"))
    I = rows(os.path.join(d, "idle.jsonl"))
    paced = [r for r in R if "restart" not in r["label"] and r["label"] not in SUPERSEDED]
    print("### Paced rounds\n")
    print("| Run | Realtime checks | Live-end frames | Latency p50 / p99 / max ms | Broker CPU/s | PostgreSQL CPU/s "
          "| `lakectl` CPU/s | Broker mean / peak RSS MB | Lake lag p50 / max s |")
    print("|---|---|---|---|---|---|---|---|---|")
    for r in paced:
        s, p, res, w = r.get("summary") or {}, r.get("probe") or {}, r.get("resources") or {}, r["wall_s"]
        b, pg, lk = broker_res(res), res.get(PG) or {}, res.get("d9-lakectl") or {}
        lat = f"{f(p.get('lat_ms_p50'), 1)} / {f(p.get('lat_ms_p99'), 1)} / {f(p.get('lat_ms_max'), 0)}"
        print(f"| {r['label']} | {s.get('query-realtime', 'n/a (span)')} | {f(p.get('frames'))} | {lat} "
              f"| {f(b.get('cpu_s', 0) / w, 2)} | {f(pg.get('cpu_s', 0) / w, 2)} | {f(lk.get('cpu_s', 0) / w, 2)} "
              f"| {f(b.get('mean_rss_mb'))} / {f(b.get('peak_rss_mb'))} | {f(s.get('lag_s_p50'))} / {f(s.get('lag_s_max'))} |")
    print("\n### Restart\n")
    print("| Broker | Checks | Live-end frames (sent 183,600) | Broker back on its port s | Live-end silence s "
          "| Latency p50 / p99 / max ms |")
    print("|---|---|---|---|---|---|")
    for r in R:
        if "restart" not in r["label"]:
            continue
        s, p, rs = r.get("summary") or {}, r.get("probe") or {}, r.get("restart") or {}
        gap = max([g["s"] for g in p.get("gaps") or []], default=None)
        print(f"| {r['broker']} | {s.get('query-realtime')} | {f(p.get('frames'))} | {f(rs.get('port_back_s'), 1)} "
              f"| {f(gap, 1) if gap else 'none over 2 s'} | {f(p.get('lat_ms_p50'), 1)} / {f(p.get('lat_ms_p99'), 0)} / {f(p.get('lat_ms_max'), 0)} |")
    print("\n### Backlog (day tier)\n")
    print("| Broker | Produce rows/s | Broker CPU s (produce) | Disk MB | Bare drain rows/s | Broker CPU s (bare drain) "
          "| `lakectl` drain rows/s | `lakectl` drain s |")
    print("|---|---|---|---|---|---|---|---|")
    for b in B:
        pr, bd, ld = b["produce"], b["bare_drain"], b["lakectl_drain"]
        prr, bdr = broker_res(b.get("produce_resources") or {}), broker_res(b.get("bare_drain_resources") or {})
        print(f"| {b['broker']} | {f(pr['produce_rows_s'])} | {f(prr.get('cpu_s'), 1)} | {f((b.get('disk_bytes') or 0) / 1e6)} "
              f"| {f(bd['rows_s'])} | {f(bdr.get('cpu_s'), 1)} | {f(ld.get('rows_s'))} | {f(ld.get('drain_s'), 1)} |")
    if I:
        print("\n### Idle (no traffic, 60 s each)\n")
        print("| Broker | Nothing attached: CPU/s, RSS MB | `lakectl` attached | Live-end probe attached |")
        print("|---|---|---|---|")
        for i in I:
            cell = lambda x: f"{f((x or {}).get('cpu_s', 0) / 60, 3)}, {f((x or {}).get('mean_rss_mb'))}"
            print(f"| {i['broker']} | {cell(i.get('nothing'))} | {cell(i.get('lakectl'))} | {cell(i.get('probe'))} |")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "results/d9")
