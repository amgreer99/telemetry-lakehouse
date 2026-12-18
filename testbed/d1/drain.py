"""D1 backlog drain: how fast does each writer empty a full Kafka topic?   SYNTHETIC DATA ONLY.

The ceiling test from the wiki's demo D1. Every stack gets the same backlog: a whole testbed dataset written to
`tlm.rt` as ADR 0008 typed frames as fast as the feeder can go, with **no consumer running**. Then the writer(s)
start, and we time until every row is committed and queryable. A drain measures the writer, not the feeder, which
the paced runs cannot do once the writer is faster than the feeder (D0: lakectl >= 250k rows/s, feeder ~470k).

    python testbed/d1/drain.py --stack lakectl --workers 4 --data data/day-s0 --out results/d1/drain.jsonl
    python testbed/d1/drain.py --stack arc-msgpack --data data/day-s0 --out ...
    python testbed/d1/drain.py --stack iceberg-connect --commit-s 60 --data data/day-s0 --out ...

Stacks:
  lakectl          N `lakectl ingest` containers (LAKECTL_PARTITION=i), topic with N partitions keyed by packet.
                   Needs `./lake.sh reset && ./lake.sh d0-up` first; the script stops the stack's own writer.
  arc-msgpack/-lp  Arc server on :8100 (lakehouse-testbed stacks/arc/run.sh), the adapter's Kafka bridge.
  iceberg-connect  Kafka Connect on :8083 with the Iceberg sink (lakehouse-testbed stacks/iceberg-connect).

Rows are counted where the stack makes them visible: the DuckLake catalog (live files of tlm.telemetry), Arc's
SQL count, or the Iceberg snapshot's total-records.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(ROOT, "lake"))
BS = "localhost:29092"
PG = "dbname=lake host=localhost port=5433 user=postgres password=pg-admin-demo"


# lakectl logs "commit: partition P, S s, attempt N" and "commit conflict: partition P, attempt N: <error>";
# the error text itself can contain "commit: ", so match the whole prefix.
COMMIT_RE = re.compile(r"commit: partition \d+, ([\d.]+) s, attempt")
CONFLICT_RE = re.compile(r"commit conflict: partition \d+, attempt")

def sh(*a, check=True):
    return subprocess.run(a, capture_output=True, text=True, check=check, cwd=ROOT)


def recreate_topic(name, partitions):
    """Unlimited retention: the frames carry the synthetic dataset's ert (a past date) as their Kafka timestamp, so a
    3-day retention would let the broker delete the backlog before a writer starts."""
    from confluent_kafka.admin import AdminClient, NewTopic
    a = AdminClient({"bootstrap.servers": BS})
    if name in a.list_topics(timeout=10).topics:
        for f in a.delete_topics([name]).values():
            f.result()
        for _ in range(60):
            if name not in a.list_topics(timeout=10).topics:
                break
            time.sleep(0.5)
    for _ in range(60):
        try:
            for f in a.create_topics([NewTopic(name, partitions, 1, config={"retention.ms": "-1"})]).values():
                f.result()
            return
        except Exception:
            time.sleep(1)
    raise RuntimeError(f"cannot create {name}")


def feed_backlog(data_dir):
    """The whole dataset as frames, asap, clean profile. Returns (rows, frames, seconds)."""
    from lakehouse_testbed import feed, stream
    from lakehouse_testbed.generate import load_manifest
    from lakehouse_testbed.model import Spacecraft
    from lakehouse_testbed.scale import Scale
    sc = Spacecraft(Scale.from_dict(load_manifest(data_dir)["scale"]))
    sink = feed.make_sink("kafka-frames", bootstrap=BS, rt_topic="tlm.rt", dict_topic="tlm.dict")
    pacer = feed.Pacer("asap", sc.points_per_second)
    res = feed.run(sc, stream.deliveries(sc, "clean", step_ms=pacer.step_ms()), sink, pacer)
    return res["rows"], res["frames"], res["flushed_seconds"]


# --- per-stack row counters ----------------------------------------------------------------------------------------
def lake_rows():
    import psycopg2
    with psycopg2.connect(PG) as c, c.cursor() as cur:
        cur.execute("""SELECT coalesce(sum(f.record_count), 0), count(*) FROM ducklake_data_file f
                       JOIN ducklake_table t USING (table_id)
                       WHERE t.table_name = 'telemetry' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL""")
        n, files = cur.fetchone()
        cur.execute("SELECT count(*) FROM ducklake_snapshot")
        snaps = cur.fetchone()[0]
    return int(n), dict(files=int(files), snapshots=int(snaps))


def cgroup(container):
    """CPU seconds and peak memory of one container from its cgroup (v1 on the test box, v2 elsewhere)."""
    r = sh("docker", "exec", container, "sh", "-c",
           "cat /sys/fs/cgroup/cpuacct/cpuacct.usage /sys/fs/cgroup/memory/memory.max_usage_in_bytes 2>/dev/null || "
           "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.peak", check=False)
    lines = r.stdout.split("\n")
    if lines and lines[0].strip().isdigit() and len(lines) > 1 and lines[1].strip().isdigit():
        return dict(cpu_s=int(lines[0]) / 1e9, peak_mb=int(lines[1]) / 1e6)
    out = {}
    for line in lines:
        p = line.split()
        if len(p) == 2 and p[0] == "usage_usec":
            out["cpu_s"] = int(p[1]) / 1e6
        elif len(p) == 1 and p[0].isdigit():
            out["peak_mb"] = int(p[0]) / 1e6
    return out


def run_lakectl(args, man, total):
    from testbed_adapter import TelemetryLakehouse
    sh("docker", "compose", "stop", "lakectl", "live-edge", check=False)
    for i in range(16):
        sh("docker", "rm", "-f", f"d1-w{i}", check=False)
    ad = TelemetryLakehouse(read="catalog")
    ad.setup(args.data, man)
    recreate_topic("tlm.rt", args.workers)
    rows, frames, feed_s = feed_backlog(args.data)
    print(f"backlog: {rows:,} rows, {frames:,} frames in {feed_s:.1f} s", flush=True)
    t0 = time.time()
    names = []
    for i in range(args.workers):
        n = f"d1-w{i}"
        sh("docker", "compose", "run", "-d", "--no-deps", "--name", n, "-e", f"LAKECTL_PARTITION={i}",
           "-e", f"LAKECTL_FLUSH_S={args.flush_s}", "-e", f"LAKECTL_MAX_ROWS={args.max_rows}", "-e", f"LAKECTL_POLL_MAX={args.poll_max}",
           "lakectl", "python", "-m", "lakectl", "ingest")
        names.append(n)
    done, extra, n = None, {}, 0
    while time.time() - t0 < args.timeout:
        n, extra = lake_rows()
        if n >= rows:
            done = time.time() - t0
            break
        time.sleep(0.5)
    res = dict(rows=rows, visible_rows=n, frames=frames, feed_s=feed_s, drain_s=done,
               rows_per_s=(rows / done) if done else None, **extra)
    logs = {w: sh("docker", "logs", w, check=False).stdout for w in names}
    res["worker_stats"] = [dict(name=w, **cgroup(w),
                           commits=len(COMMIT_RE.findall(logs[w])), conflicts=len(CONFLICT_RE.findall(logs[w])),
                           commit_s=[float(x) for x in COMMIT_RE.findall(logs[w])])
                      for w in names]
    res["cpu_s"] = sum(w.get("cpu_s", 0) for w in res["worker_stats"])
    res["commits"] = sum(w["commits"] for w in res["worker_stats"])
    res["conflicts"] = sum(w["conflicts"] for w in res["worker_stats"])
    cs = sorted(x for w in res["worker_stats"] for x in w["commit_s"])
    if cs:
        res["commit_s_p50"], res["commit_s_max"] = cs[len(cs) // 2], cs[-1]
    if done:
        res["commits_per_s"] = res["commits"] / done
    res["peak_mb_total"] = sum(w.get("peak_mb", 0) for w in res["worker_stats"])
    if args.keep_logs:
        os.makedirs(args.keep_logs, exist_ok=True)
        for w, txt in logs.items():
            open(os.path.join(args.keep_logs, f"{args.label}-{w}.log"), "w").write(txt)
    for w in names:     # a normal stop first (SIGTERM), so a writer with OTel on pushes its last metrics (D6)
        sh("docker", "stop", "-t", "15", w, check=False)
        sh("docker", "rm", "-f", w, check=False)
    ad.close()
    return res


def proc_usage(match):
    import psutil
    for p in psutil.process_iter(["name", "cmdline"]):
        if match(p):
            c, m = p.cpu_times(), p.memory_info()
            return dict(cpu_s=c.user + c.system, rss_mb=m.rss / 1e6)
    return {}


def run_adapter(args, man, kind):
    import psutil
    from lakehouse_testbed.adapters import get
    kafka = dict(bootstrap=BS, rt_topic="tlm.rt", dict_topic="tlm.dict", from_beginning=True)
    sh("docker", "compose", "stop", "lakectl", "live-edge", check=False)
    recreate_topic("tlm.rt", 1)
    rows, frames, feed_s = feed_backlog(args.data)
    print(f"backlog: {rows:,} rows, {frames:,} frames in {feed_s:.1f} s", flush=True)
    me = psutil.Process()
    if kind.startswith("arc"):
        ad = get("arc", protocol=kind.split("-")[1], kafka=kafka, data_dir=args.arc_data)
        server = lambda: proc_usage(lambda p: p.info["name"] == "arc")

        def count():
            try:
                return int(ad.sql("SELECT count(*) AS n FROM tlm").column("n")[0].as_py()), {}
            except RuntimeError:
                return 0, {}
    else:
        ad = get("iceberg-connect", commit_interval_ms=int(args.commit_s * 1000), kafka=kafka)
        server = lambda: proc_usage(lambda p: any("ConnectDistributed" in x for x in (p.info["cmdline"] or [])))

        def count():
            s = ad.cat.load_table("tlm.telemetry").current_snapshot()
            return (int(s.summary.additional_properties.get("total-records", s.summary["total-records"])) if s else 0), {}
    s0, c0 = server(), me.cpu_times()
    t0 = time.time()
    ad.setup(args.data, man)                    # starts the bridge, from the beginning of tlm.rt
    done, n = None, 0
    while time.time() - t0 < args.timeout:
        n, _ = count()
        if n >= rows:
            done = time.time() - t0
            break
        time.sleep(0.5)
    s1, c1 = server(), me.cpu_times()
    st = ad.stats()
    res = dict(rows=rows, visible_rows=n, frames=frames, feed_s=feed_s, drain_s=done,
               rows_per_s=(rows / done) if done else None,
               server_cpu_s=(s1.get("cpu_s", 0) - s0.get("cpu_s", 0)), server_rss_mb=s1.get("rss_mb"),
               bridge_cpu_s=(c1.user + c1.system) - (c0.user + c0.system), stats=st)
    res["cpu_s"] = res["server_cpu_s"] + res["bridge_cpu_s"]
    ad.close()
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stack", required=True, choices=["lakectl", "arc-msgpack", "arc-lp", "iceberg-connect"])
    ap.add_argument("--data", required=True)
    ap.add_argument("--workers", type=int, default=1)
    ap.add_argument("--flush-s", type=float, default=5,
                    help="lakectl batch timer; short, so a drain measures throughput and batches fill by row count")
    ap.add_argument("--commit-s", type=float, default=10, help="Iceberg sink commit interval, short for the same reason")
    ap.add_argument("--poll-max", type=int, default=5000,
                    help="lakectl: frames per Kafka poll (a batch closes only between polls; small values force small commits)")
    ap.add_argument("--max-rows", type=int, default=2_000_000,
                    help="lakectl batch row limit; small values turn a drain into a catalog commit-rate test")
    ap.add_argument("--timeout", type=float, default=1800)
    ap.add_argument("--arc-data", default="/home/user/arc-run/data/arc")
    ap.add_argument("--label", default=None)
    ap.add_argument("--keep-logs", default=None)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    args.label = args.label or f"{args.stack}-w{args.workers}"
    man = json.load(open(os.path.join(args.data, "manifest.json")))
    if args.stack == "lakectl":
        res = run_lakectl(args, man, None)
    else:
        res = run_adapter(args, man, args.stack)
    import platform

    from lakehouse_testbed.harness import dataset_digest
    res.update(label=args.label, stack=args.stack, workers=args.workers, flush_s=args.flush_s, commit_s=args.commit_s,
               max_rows=args.max_rows, poll_max=args.poll_max,
               data=os.path.basename(os.path.normpath(args.data)), dataset_sha256=dataset_digest(man),
               host=platform.node(), cpus=os.cpu_count(), at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    if res.get("rows_per_s") and res.get("cpu_s"):
        res["cpu_us_per_row"] = res["cpu_s"] * 1e6 / res["rows"]
    print(json.dumps({k: v for k, v in res.items() if k not in ("worker_stats", "stats")}, default=str))
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "a") as f:
        f.write(json.dumps(res, default=str) + "\n")


if __name__ == "__main__":
    main()
