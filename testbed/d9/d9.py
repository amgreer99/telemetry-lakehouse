"""Demo D9, broker bake-off: Kafka 4 vs Nisshi (SQLite, PostgreSQL) vs Apache Iggy vs NATS JetStream.   SYNTHETIC DATA ONLY.

Every broker carries the same ADR 0008 typed frames from the testbed feeder, and the same `lakectl ingest` writes
them into the lake (LAKE_BROKER picks the client in lakecore.brokers; Kafka and Nisshi share the Kafka client).
So the D0 harness and answer key judge every broker the same way; only L2 changes.

    python testbed/d9/d9.py up      <broker>                start the broker (host network), stop the D0 writer
    python testbed/d9/d9.py writer  <broker> [--flush-s 60]  start `lakectl ingest` against it (container d9-lakectl)
    python testbed/d9/d9.py round   <broker> <scenario>      write a round config and run `testbed round`, with a
                                                             tail probe and broker CPU/RSS sampling beside it
    python testbed/d9/d9.py backlog <broker> --data DIR      produce a whole dataset asap, then drain it twice:
                                                             a bare consumer (decode only) and lakectl
    python testbed/d9/d9.py down    <broker>

Brokers: kafka (the D0 stack's apache/kafka 4.1.0 on :29092), nisshi-sqlite and nisshi-pg (Nisshi 0.9.1 on :9092;
the PostgreSQL store is a database `nisshi` in the lake's own PostgreSQL 18, which is the point of Nisshi), iggy
(apache/iggy 0.10.0 on :8090), nats (nats 2.14 with JetStream on :4222). Each runs with its defaults except where
written below. Results: JSON lines in results/d9/.
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(ROOT, "lake"))
NISSHI_BIN = os.environ.get("NISSHI_BIN", "/tmp/build/nisshi/target/release/nisshi")
PG_ADMIN = "postgres://postgres:pg-admin-demo@127.0.0.1:5433"
OUT = os.path.join(ROOT, "results", "d9")
PG_CONTAINER = "telemetry-lakehouse-postgres-1"

BROKERS = {
    "kafka": dict(proto="kafka", container="telemetry-lakehouse-kafka-1", bootstrap="localhost:29092"),
    "nisshi-sqlite": dict(proto="kafka", container="d9-broker", bootstrap="localhost:9092"),
    "nisshi-pg": dict(proto="kafka", container="d9-broker", bootstrap="localhost:9092"),
    "nisshi-memory": dict(proto="kafka", container="d9-broker", bootstrap="localhost:9092"),
    "iggy": dict(proto="iggy", container="d9-broker", url="iggy://iggy:iggy@127.0.0.1:8090"),
    "nats": dict(proto="nats", container="d9-broker", url="nats://127.0.0.1:4222"),
}


def sh(*a, check=True, **kw):
    return subprocess.run(a, capture_output=True, text=True, check=check, cwd=ROOT, **kw)


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ------------------------------------------------------------------------------------------------ broker lifecycle
def broker_cmd(name):
    """docker run arguments for each broker; every one on the host network, data inside the container."""
    base = ["docker", "run", "-d", "--name", "d9-broker", "--network", "host"]
    if name.startswith("nisshi"):
        store = {"nisshi-sqlite": "sqlite:///data/nisshi.db", "nisshi-memory": "memory://nisshi/",
                 "nisshi-pg": f"{PG_ADMIN}/nisshi"}[name]
        return base + ["-v", f"{NISSHI_BIN}:/usr/local/bin/nisshi:ro", "python:3.13-slim", "sh", "-c",
                       "mkdir -p /data && exec nisshi broker --listener-url tcp://0.0.0.0:9092 "
                       f"--advertised-listener-url tcp://localhost:9092 --storage-engine {store}"]
    if name == "iggy":
        # Iggy 0.10 needs io_uring, which Docker's default seccomp profile blocks: the server refuses to start
        return base + ["--security-opt", "seccomp=unconfined", "-e", "IGGY_ROOT_USERNAME=iggy",
                       "-e", "IGGY_ROOT_PASSWORD=iggy", "apache/iggy:latest"]
    if name == "nats":
        return base + ["nats:2.14-alpine", "-js", "-sd", "/data", "-m", "8222"]
    raise ValueError(name)


def wait_port(port, timeout=120):
    import socket
    t = time.time()
    while time.time() - t < timeout:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return time.time() - t
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"port {port} not up")


def port_of(name):
    return {"kafka": 29092, "iggy": 8090, "nats": 4222}.get(name, 9092)


def up(name):
    sh("docker", "compose", "stop", "lakectl", "live-edge", check=False)
    sh("docker", "rm", "-f", "d9-broker", "d9-lakectl", check=False)
    if name == "kafka":
        return dict(start_s=wait_port(29092))
    if name == "nisshi-pg":
        sh("docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-qc", "DROP DATABASE IF EXISTS nisshi", check=False)
        sh("docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-qc", "CREATE DATABASE nisshi")
    t = time.time()
    sh(*broker_cmd(name))
    wait_port(port_of(name))
    if name == "iggy":
        time.sleep(1)
    el = round(time.time() - t, 2)
    if BROKERS[name]["proto"] == "kafka":     # what `lakectl init` does on the D0 Kafka: tlm.rt (3 days), tlm.dict compacted
        from confluent_kafka.admin import AdminClient, NewTopic
        a = AdminClient({"bootstrap.servers": BROKERS[name]["bootstrap"]})
        for f in a.create_topics([NewTopic("tlm.rt", 1, 1, config={"retention.ms": str(3 * 86400 * 1000)}),
                                  NewTopic("tlm.dict", 1, 1, config={"cleanup.policy": "compact"})]).values():
            f.result(30)
    return dict(start_s=el)


def down(name):
    sh("docker", "rm", "-f", "d9-broker", "d9-lakectl", check=False)


def env_for(name):
    b = BROKERS[name]
    e = {"LAKE_BROKER": b["proto"]}
    if b["proto"] == "kafka":
        e["KAFKA"] = b["bootstrap"]
    elif b["proto"] == "nats":
        e["NATS_URL"] = b["url"]
    else:
        e["IGGY_URL"] = b["url"]
    return e


def writer(name, flush_s=60, max_rows=2_000_000, cname="d9-lakectl"):
    sh("docker", "rm", "-f", cname, check=False)
    e = dict(env_for(name), PG_HOST="127.0.0.1", PG_PORT="5433", S3_ENDPOINT="127.0.0.1:7070",
             LAKECTL_FLUSH_S=str(flush_s), LAKECTL_MAX_ROWS=str(max_rows), TZ="UTC")
    args = ["docker", "run", "-d", "--name", cname, "--network", "host", "-v", f"{ROOT}/lake:/opt/lake/lake:ro"]
    for k, v in e.items():
        args += ["-e", f"{k}={v}"]
    sh(*args, "telemetry-lakehouse/lake:dev", "python", "-m", "lakectl", "ingest")


# ------------------------------------------------------------------------------------------------ resource sampling
def container_pid(c):
    r = sh("docker", "inspect", "-f", "{{.State.Pid}}", c, check=False)
    return int(r.stdout.strip() or 0)


def proc_tree(pid):
    import psutil
    try:
        p = psutil.Process(pid)
        ps = [p] + p.children(recursive=True)
    except psutil.Error:
        return None
    cpu = rss = 0.0
    for q in ps:
        try:
            t = q.cpu_times()
            cpu += t.user + t.system
            rss += q.memory_info().rss
        except psutil.Error:
            pass
    return cpu, rss / 1e6


class Sampler:
    """CPU seconds and RSS of named containers once a second (process trees from the host, so a restart is seen)."""

    def __init__(self, containers):
        self.cs, self.samples, self.stop_ev = containers, [], threading.Event()
        self.base = {}

    def start(self):
        self.t = threading.Thread(target=self.loop, daemon=True)
        self.t.start()
        return self

    def loop(self):
        acc = {c: 0.0 for c in self.cs}         # cpu of processes that ended (a restart) is kept
        last = {}
        while not self.stop_ev.is_set():
            row = {"t": time.time()}
            for c in self.cs:
                pid = container_pid(c)
                r = proc_tree(pid) if pid else None
                if r is None:
                    row[c] = None
                    continue
                cpu, rss = r
                if c in last and (last[c][0] != pid or cpu < last[c][1]):
                    acc[c] += last[c][1]
                last[c] = (pid, cpu)
                row[c] = dict(cpu_s=acc[c] + cpu, rss_mb=rss)
            self.samples.append(row)
            self.stop_ev.wait(1.0)

    def stop(self):
        self.stop_ev.set()
        self.t.join()
        out = {}
        for c in self.cs:
            v = [s[c] for s in self.samples if s.get(c)]
            if len(v) >= 2:
                out[c] = dict(cpu_s=round(v[-1]["cpu_s"] - v[0]["cpu_s"], 2), peak_rss_mb=round(max(x["rss_mb"] for x in v), 1),
                              mean_rss_mb=round(sum(x["rss_mb"] for x in v) / len(v), 1))
        return out


def broker_containers(name):
    # the lake's PostgreSQL always: it is the catalog for every run, and Nisshi's store in nisshi-pg
    return [BROKERS[name]["container"], "telemetry-lakehouse-postgres-1"]


# ------------------------------------------------------------------------------------------------ tail probe
def stamp_of(headers):
    for k, v in headers or []:
        if k == "t_send_us":
            return int(v)
    return None


class Probe:
    """A consumer at the live end of tlm.rt, as the live edge is: latency = receive wall clock - the feeder's send
    stamp (header t_send_us), same host so no clock skew. Also counts frames by seq for loss/duplicate checks."""

    def __init__(self, name):
        self.name, self.lat, self.stop_ev, self.frames, self.gaps = name, [], threading.Event(), 0, []
        self.err = None

    def start(self):
        self.t = threading.Thread(target=self.run_safe, daemon=True)
        self.t.start()
        time.sleep(2)
        return self

    def run_safe(self):
        try:
            {"kafka": self.run_kafka, "nats": self.run_nats, "iggy": self.run_iggy}[BROKERS[self.name]["proto"]]()
        except Exception as e:
            self.err = repr(e)

    def note(self, t_send):
        now = time.time_ns() // 1000
        if t_send:
            self.lat.append(now - t_send)
        self.frames += 1
        if self.last_rx and now - self.last_rx > 2_000_000:       # a 2 s silence while frames were flowing
            self.gaps.append(dict(at=self.last_rx, s=(now - self.last_rx) / 1e6))
        self.last_rx = now

    last_rx = None

    def run_kafka(self):
        from confluent_kafka import OFFSET_END, Consumer, TopicPartition
        c = Consumer({"bootstrap.servers": BROKERS[self.name]["bootstrap"], "group.id": "d9-probe",
                      "enable.auto.commit": False, "fetch.wait.max.ms": 10, "fetch.min.bytes": 1})
        c.assign([TopicPartition("tlm.rt", 0, OFFSET_END)])
        while not self.stop_ev.is_set():
            # poll(), not consume(n): consume waits for n messages or its timeout, which would add up to the timeout
            m = c.poll(0.2)
            if m is not None and not m.error():
                self.note(stamp_of(m.headers()))
        c.close()

    def run_nats(self):
        import asyncio

        async def go():
            import nats
            from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy
            nc = await nats.connect(BROKERS[self.name]["url"], max_reconnect_attempts=-1)
            js = nc.jetstream()
            for _ in range(100):
                try:
                    await js.stream_info("TLM_RT")
                    break
                except Exception:
                    await asyncio.sleep(0.2)
            q = asyncio.Queue()

            async def cb(m):
                self.note(int(m.headers["t_send_us"]) if m.headers and "t_send_us" in m.headers else None)
            # an ordered push consumer from new messages: what a live display would use
            await js.subscribe("tlm.rt", cb=cb, ordered_consumer=True,
                               config=ConsumerConfig(deliver_policy=DeliverPolicy.NEW, ack_policy=AckPolicy.NONE))
            while not self.stop_ev.is_set():
                await asyncio.sleep(0.2)
            await nc.close()
        asyncio.run(go())

    def run_iggy(self):
        import asyncio
        import datetime as dt

        import apache_iggy as ig

        async def go():
            c = ig.IggyClient.from_connection_string(BROKERS[self.name]["url"])
            await c.connect()
            strat = None
            while not self.stop_ev.is_set():
                try:
                    if strat is None:
                        p = await c.poll_messages("tlm", "rt", partition_id=0, consumer=ig.Consumer.Single("d9-probe"),
                                                  polling_strategy=ig.PollingStrategy.Last(), options=ig.PollOptions(count=1))
                        ms = p.messages
                        nxt = (ms[-1].offset() + 1) if ms else 0
                        strat = ig.PollingStrategy.Offset(nxt)
                        continue
                    p = await c.poll_messages("tlm", "rt", partition_id=0, consumer=ig.Consumer.Single("d9-probe"),
                                              polling_strategy=strat,
                                              options=ig.PollOptions(count=1000, max_bytes=16 << 20,
                                                                     max_wait=dt.timedelta(milliseconds=200)))
                except Exception:
                    await asyncio.sleep(0.2)
                    continue
                ms = p.messages
                for m in ms:
                    h = {(k.value if hasattr(k, "value") else k): (v.value if hasattr(v, "value") else v)
                         for k, v in (m.user_headers() or {}).items()}
                    self.note(h.get("t_send_us"))
                if ms:
                    strat = ig.PollingStrategy.Offset(ms[-1].offset() + 1)
                else:
                    await asyncio.sleep(0.005)       # Iggy answers at once when empty unless max_wait is honoured
        asyncio.run(go())

    def stop(self):
        self.stop_ev.set()
        self.t.join(10)
        import numpy as np
        out = dict(frames=self.frames, error=self.err, gaps=self.gaps[:20])
        if self.lat:
            a = np.array(self.lat) / 1000.0
            out.update(lat_ms_p50=round(float(np.percentile(a, 50)), 2), lat_ms_p99=round(float(np.percentile(a, 99)), 2),
                       lat_ms_p999=round(float(np.percentile(a, 99.9)), 2), lat_ms_max=round(float(a.max()), 2),
                       stamped=len(a))
        return out


# ------------------------------------------------------------------------------------------------ paced rounds
SCENARIOS = {
    # name: (profile, pace, span_s, repeats). span_s feeds only the start and skips the checks (rate and lag only).
    "clean-100x": ("clean", "speed:100", None, 2),
    "duplicates-100x": ("duplicates", "speed:100", None, 1),
    "clean-10x": ("clean", "speed:10", 1800, 1),
    "clean-1x": ("clean", "speed:1", 300, 1),
}


def sink_kw(name, msg_id=False):
    b = BROKERS[name]
    if b["proto"] == "kafka":
        return "kafka-frames", dict(bootstrap=b["bootstrap"], rt_topic="tlm.rt", dict_topic="tlm.dict", stamp=True)
    if b["proto"] == "nats":
        return "nats-frames", dict(url=b["url"], stamp=True, msg_id=msg_id)
    return "iggy-frames", dict(url=b["url"], stamp=True)


def toml_val(v):
    return json.dumps(v) if not isinstance(v, bool) else ("true" if v else "false")


def round_cfg(name, scen, label, data):
    prof, pace, span, rep = SCENARIOS[scen]
    path, skw = sink_kw(name, msg_id=label.endswith("msgid"))
    if label.endswith("linger0") and path == "kafka-frames":    # the C2 producer's 25 ms linger off (D9 variant)
        skw["producer_config"] = {"linger.ms": 0}
    out = os.path.join("results", "d9", "rounds", label)
    lines = [f"# D9 {label}: written by testbed/d9/d9.py. SYNTHETIC DATA ONLY.", f'round = "d9"', f'out = "{out}"',
             "timeout_s = 3600", "[limits]", "threads = 4", "[[datasets]]", 'tier = "tiny"', "seed = 0", f'dir = "{data}"',
             "[[stacks]]", f'name = "lakectl-{label}"', 'adapter = "testbed_adapter:TelemetryLakehouse"',
             'kwargs = { read = "catalog" }', "[[scenarios]]", f'name = "{scen}"', 'kind = "stream"', f'path = "{path}"',
             f'profile = "{prof}"', f'pace = "{pace}"', "visible_timeout_s = 900", f"repeats = {rep}"]
    if span:
        lines.append(f"span_s = {span}")
    lines.append("[scenarios.sink]")
    lines += [f"{k} = {toml_val(v)}" for k, v in skw.items() if not isinstance(v, dict)]
    for k, v in skw.items():
        if isinstance(v, dict):
            lines += [f"[scenarios.sink.{k}]"] + [f'"{kk}" = {toml_val(vv)}' for kk, vv in v.items()]
    os.makedirs(os.path.join(ROOT, out), exist_ok=True)
    p = os.path.join(ROOT, out, "round.toml")
    open(p, "w").write("\n".join(lines) + "\n")
    return p, out


def restart_after(name, delay, record):
    """Restart the broker `delay` s into the feed (docker restart: SIGTERM, then start with the same data)."""
    time.sleep(delay)
    c = BROKERS[name]["container"]
    t = time.time()
    sh("docker", "restart", "-t", "10", c, check=False)
    record["restart_cmd_s"] = round(time.time() - t, 2)
    record["port_back_s"] = round(time.time() - t, 2) + wait_port(port_of(name), 300)
    record["restart_at"] = t


def do_round(a):
    os.makedirs(OUT, exist_ok=True)
    label = a.label or f"{a.broker}-{a.scenario}"
    cfg, out = round_cfg(a.broker, a.scenario, label, a.data)
    writer(a.broker, a.flush_s)
    time.sleep(3)
    smp = Sampler(broker_containers(a.broker) + ["d9-lakectl"]).start()
    probe = Probe(a.broker).start()
    rec = {}
    th = None
    if a.restart_at:
        th = threading.Thread(target=restart_after, args=(a.broker, a.restart_at, rec), daemon=True)
        th.start()
    t0 = time.time()
    r = subprocess.run(["testbed", "round", "--config", cfg], cwd=ROOT, env=dict(os.environ, PYTHONPATH="lake"),
                       capture_output=True, text=True)
    wall = time.time() - t0
    if th:
        th.join(1)
    res = dict(label=label, broker=a.broker, scenario=a.scenario, flush_s=a.flush_s, wall_s=round(wall, 1),
               round_rc=r.returncode, round_out=out, probe=probe.stop(), resources=smp.stop(), restart=rec)
    if res["probe"].get("gaps") and rec.get("restart_at"):
        g = [x for x in res["probe"]["gaps"] if x["at"] / 1e6 >= rec["restart_at"] - 5]
        res["probe_gap_after_restart_s"] = round(g[0]["s"], 2) if g else 0.0
    res["writer_log_tail"] = sh("docker", "logs", "--tail", "5", "d9-lakectl", check=False).stderr[-1500:]
    res["broker_log_tail"] = sh("docker", "logs", "--tail", "20", BROKERS[a.broker]["container"], check=False).stderr[-3000:]
    res["summary"] = summarise_round(out)
    open(os.path.join(OUT, "rounds.jsonl"), "a").write(json.dumps(res) + "\n")
    print(r.stdout[-3000:], r.stderr[-3000:])
    log(json.dumps({k: res[k] for k in ("label", "probe", "resources", "restart", "summary")}, default=str)[:3000])


def summarise_round(out):
    import glob

    import pyarrow.parquet as pq
    f = glob.glob(os.path.join(ROOT, out, "**", "results.parquet"), recursive=True)
    if not f:
        return None
    t = pq.read_table(f[0]).to_pylist()
    s = {}
    for ph in ("query-realtime", "query"):
        q = [r for r in t if r["phase"] == ph and r.get("query")]
        if q:
            s[ph] = f"{sum(1 for r in q if r['correct'])}/{len(q)}"
    for r in t:
        if r.get("metric") in ("ingest_rows_per_s", "lag_s_p50", "lag_s_max", "lag_s_p99"):
            s[r["metric"]] = r["value"]
    s["skips_or_errors"] = [r["message"] for r in t if r["phase"] in ("skip", "error") and r.get("message")][:3]
    return s


# ------------------------------------------------------------------------------------------------ backlog: produce ceiling + drains
def feed_asap(name, data):
    from lakehouse_testbed import feed, stream
    from lakehouse_testbed.generate import load_manifest
    from lakehouse_testbed.model import Spacecraft
    from lakehouse_testbed.scale import Scale
    sc = Spacecraft(Scale.from_dict(load_manifest(data)["scale"]))
    kind, kw = sink_kw(name)
    kw.pop("stamp")
    if kind == "kafka-frames":
        recreate_kafka_topic(name)
    sink = feed.make_sink(kind, **kw)
    pacer = feed.Pacer("asap", sc.points_per_second)
    r = feed.run(sc, stream.deliveries(sc, "clean", step_ms=pacer.step_ms()), sink, pacer)
    return dict(rows=r["rows"], frames=r["frames"], produce_s=round(r["flushed_seconds"], 2),
                produce_rows_s=round(r["rows"] / r["flushed_seconds"]), produce_frames_s=round(r["frames"] / r["flushed_seconds"]),
                bytes=r["sink_stats"].get("bytes"))


def recreate_kafka_topic(name):
    """Unlimited retention, as in D1 (the frames carry a past ert as their Kafka timestamp)."""
    from confluent_kafka.admin import AdminClient, NewTopic
    a = AdminClient({"bootstrap.servers": BROKERS[name]["bootstrap"]})
    have = a.list_topics(timeout=10).topics
    if "tlm.rt" in have:
        for f in a.delete_topics(["tlm.rt"]).values():
            f.result()
        time.sleep(2)
    for _ in range(60):
        try:
            for f in a.create_topics([NewTopic("tlm.rt", 1, 1, config={"retention.ms": "-1"})]).values():
                f.result()
            break
        except Exception:
            time.sleep(1)
    if "tlm.dict" not in have:
        try:
            for f in a.create_topics([NewTopic("tlm.dict", 1, 1, config={"cleanup.policy": "compact"})]).values():
                f.result()
        except Exception:
            pass


def bare_drain(name, frames_expected):
    """Read the whole topic from offset 0 with lakecore.brokers and decode every frame; no lake writes."""
    os.environ.update(env_for(name))
    import importlib

    from lakecore import brokers, frames
    importlib.reload(brokers)
    lays = {}
    for k, v in brokers.read_dict("tlm.dict", kafka=BROKERS[name].get("bootstrap")):
        if v is not None and not (k and b"manifest" in k):
            lay = frames.Layout.from_json(v)
            lays[lay.layout_id] = lay
    src = brokers.open_source("tlm.rt", 0, 0, kafka=BROKERS[name].get("bootstrap"))
    t0 = time.time()
    n = rows = 0
    idle = 0
    while n < frames_expected and idle < 20:
        got = src.poll(5000, timeout=1.0)
        idle = 0 if got else idle + 1
        for v, off, ert, _ in got:
            d = frames.decode(v, lays)
            rows += len(d[2])
        n += len(got)
    el = time.time() - t0
    src.close()
    return dict(frames=n, rows=rows, drain_s=round(el, 2), rows_s=round(rows / el), frames_s=round(n / el))


def lake_rows():
    import psycopg2
    with psycopg2.connect("dbname=lake host=localhost port=5433 user=postgres password=pg-admin-demo") as c, c.cursor() as cur:
        cur.execute("""SELECT coalesce(sum(f.record_count), 0) FROM ducklake_data_file f JOIN ducklake_table t USING (table_id)
                       WHERE t.table_name = 'telemetry' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL""")
        return int(cur.fetchone()[0])


def broker_disk(name):
    c = BROKERS[name]["container"]
    if name == "nisshi-pg":
        r = sh("docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-tAc",
               "SELECT pg_database_size('nisshi')", check=False)
        return int(r.stdout.strip() or 0)
    path = {"kafka": "/var/lib/kafka/data", "iggy": "/", "nats": "/data"}.get(name, "/data")
    # allocated blocks (du -sk), not apparent size: Kafka's sparse preallocated index files would count 10 MB each
    if name == "iggy":
        r = sh("docker", "exec", c, "sh", "-c", "du -sk /app/local_data /local_data /data 2>/dev/null", check=False)
        nums = [int(l.split()[0]) * 1024 for l in r.stdout.splitlines() if l and l.split()[0].isdigit()]
        return max(nums) if nums else None
    r = sh("docker", "exec", c, "du", "-sk", path, check=False)
    return int(r.stdout.split()[0]) * 1024 if r.stdout else None


def do_backlog(a):
    from testbed_adapter import TelemetryLakehouse
    from lakehouse_testbed.generate import load_manifest
    os.makedirs(OUT, exist_ok=True)
    man = load_manifest(a.data)
    ad = TelemetryLakehouse(read="catalog")
    ad.setup(a.data, man)
    res = dict(label=a.label or f"{a.broker}-backlog", broker=a.broker, data=a.data)
    smp = Sampler(broker_containers(a.broker)).start()
    res["produce"] = feed_asap(a.broker, a.data)
    res["produce_resources"] = smp.stop()
    res["disk_bytes"] = broker_disk(a.broker)
    log("produced", res["produce"], res["produce_resources"], res["disk_bytes"])
    smp = Sampler(broker_containers(a.broker)).start()
    res["bare_drain"] = bare_drain(a.broker, res["produce"]["frames"])
    res["bare_drain_resources"] = smp.stop()
    log("bare drain", res["bare_drain"], res["bare_drain_resources"])
    smp = Sampler(broker_containers(a.broker) + ["d9-lakectl"]).start()
    t0 = time.time()
    writer(a.broker, flush_s=5)
    done = None
    while time.time() - t0 < 1800:
        if lake_rows() >= res["produce"]["rows"]:
            done = time.time() - t0
            break
        time.sleep(0.5)
    res["lakectl_drain"] = dict(drain_s=round(done, 2) if done else None,
                                rows_s=round(res["produce"]["rows"] / done) if done else None, visible_rows=lake_rows())
    res["lakectl_drain_resources"] = smp.stop()
    log("lakectl drain", res["lakectl_drain"], res["lakectl_drain_resources"])
    sh("docker", "rm", "-f", "d9-lakectl", check=False)
    ad.close()
    open(os.path.join(OUT, "backlog.jsonl"), "a").write(json.dumps(res) + "\n")


def do_idle(a):
    """Broker CPU with no traffic for 60 s each: nothing attached, lakectl attached, the tail probe attached.
    Separates the cost of carrying data from the cost of being polled."""
    os.makedirs(OUT, exist_ok=True)
    res = dict(label=a.label or f"{a.broker}-idle", broker=a.broker)
    c = broker_containers(a.broker)
    for what in ("nothing", "lakectl", "probe"):
        extra = None
        if what == "lakectl":
            writer(a.broker, 60)
            time.sleep(5)
        if what == "probe":
            extra = Probe(a.broker).start()
        smp = Sampler(c).start()
        time.sleep(60)
        got = smp.stop()
        res[what] = got.get(c[0])
        res[what + "_postgres"] = got.get(PG_CONTAINER)
        if extra:
            extra.stop()
        sh("docker", "rm", "-f", "d9-lakectl", check=False)
        log(what, res[what])
    open(os.path.join(OUT, "idle.jsonl"), "a").write(json.dumps(res) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["up", "down", "writer", "round", "backlog", "idle"])
    ap.add_argument("broker", choices=sorted(BROKERS))
    ap.add_argument("scenario", nargs="?", choices=sorted(SCENARIOS))
    ap.add_argument("--data", default="data/tiny-s0")
    ap.add_argument("--flush-s", type=float, default=60)
    ap.add_argument("--label")
    ap.add_argument("--restart-at", type=float, help="restart the broker this many seconds into the round")
    a = ap.parse_args()
    if a.cmd == "up":
        r = up(a.broker)
        os.makedirs(OUT, exist_ok=True)
        open(os.path.join(OUT, "up.jsonl"), "a").write(json.dumps(dict(broker=a.broker, t=time.time(), **r)) + "\n")
        log("up", a.broker, r)
    elif a.cmd == "down":
        down(a.broker)
    elif a.cmd == "writer":
        writer(a.broker, a.flush_s)
    elif a.cmd == "round":
        do_round(a)
    elif a.cmd == "backlog":
        do_backlog(a)
    elif a.cmd == "idle":
        do_idle(a)


if __name__ == "__main__":
    main()
