"""Demo D4: front-door connectors, each through the same contract (ADR 0021) into the unchanged D0 stack.
SYNTHETIC DATA ONLY.

    PYTHONPATH=lake python testbed/d4/d4.py --data data/tiny-s0 --connector yamcs --scenario replay-paced \
        --out results/d4/runs.jsonl

Connectors: synthetic (the testbed in process; the control), yamcs (Yamcs 5.14 + XTCE, out of process),
fprime (F Prime GDS 4.4 + data-handler plugin). Scenarios, each on a freshly reset lake:

    clean-paced   clean delivery at --pace (default speed:100): realtime alone must pass the clean key;
                  added latency from the native send log to the connector's emit log
    replay-paced  `replay` profile (dropouts) at --pace: realtime must pass the realtime/replay key; then the dump
                  (Yamcs: replay intervals through the tm_dump link; F Prime: through the same link; synthetic: none),
                  then FD4 files for the whole span through the landing path: realtime + files must pass the clean key
    clean-asap    clean delivery as fast as the spacecraft can send: samples/s through the front door and connector;
                  then FD4 export rate; then a fresh lake loaded from the FD4 files alone must pass the clean key

Every timing is reported next to its correctness: a rate whose rows did not pass `testbed check` says so.
"""
import argparse
import glob
import json
import os
import shutil
import signal
import subprocess
import sys
import time

import numpy as np
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
WORK = os.environ.get("D4_WORK", "/tmp/d4-work")
TESTBED = os.environ.get("TESTBED", os.path.join(ROOT, "..", "lakehouse-testbed"))


def sh(*a, check=True, **kw):
    r = subprocess.run(a, capture_output=True, text=True, cwd=ROOT, **kw)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(a)}: {r.stderr[-2000:]}")
    return r


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ------------------------------------------------------------------------------------------------- the lake
def fresh_lake(flush_s):
    sh("./lake.sh", "reset")
    env = dict(os.environ, LAKE_NO_BUILD="1", LAKECTL_FLUSH_S=str(flush_s))
    sh("./lake.sh", "d0-up", env=env)
    sh("docker", "compose", "stop", "lakectl", "live-edge", check=False)    # one writer per source, started below


def start_writer(source, flush_s):
    name = f"d4-lakectl-{source}"
    sh("docker", "rm", "-f", name, check=False)
    sh("docker", "compose", "run", "-d", "--no-deps", "--name", name, "-e", f"LAKECTL_SOURCE={source}",
       "-e", f"LAKECTL_FLUSH_S={flush_s}", "lakectl", "python", "-m", "lakectl", "ingest")
    return name


def lake_rows(ad):
    return ad._writer().execute("SELECT count(*) FROM lake.tlm.telemetry").fetchall()[0][0]


def wait_settled(ad, quiet_s, timeout_s=900):
    """Until the lake's row count has not changed for quiet_s (the writer's batch timer has fired)."""
    last, since, t0 = -1, time.time(), time.time()
    while time.time() - t0 < timeout_s:
        n = lake_rows(ad)
        if n != last:
            last, since = n, time.time()
        elif time.time() - since >= quiet_s:
            return n
        time.sleep(2)
    return last


def check(ad, data, key_dir):
    from lakehouse_testbed.answers import compare
    from lakehouse_testbed.workload import QUERIES
    ad.close()                                    # a new reader sees the newest snapshot
    P = json.load(open(os.path.join(data, "answers", "params.json")))
    out = {}
    for q in QUERIES:
        t = time.time()
        try:
            got = ad.run(q.id, P)
            ok, msg = compare(pq.read_table(os.path.join(key_dir, f"{q.id}.parquet")), got, q.keys)
        except Exception as e:
            ok, msg = False, f"error: {str(e)[:200]}"
        out[q.id] = dict(ok=bool(ok), msg=msg if not ok else "", s=round(time.time() - t, 3))
    return dict(passed=sum(v["ok"] for v in out.values()), of=len(out), queries=out)


# ------------------------------------------------------------------------------------------------- processes
class Proc:
    """CPU seconds and peak RSS of a process tree (the front door, the connector)."""

    def __init__(self, pids):
        import psutil
        self.ps = []
        for p in pids:
            try:
                pr = psutil.Process(p)
                self.ps += [pr] + pr.children(recursive=True)
            except psutil.NoSuchProcess:
                pass
        self.cpu0 = self._cpu()

    def _cpu(self):
        t = 0.0
        for p in self.ps:
            try:
                c = p.cpu_times()
                t += c.user + c.system
            except Exception:
                pass
        return t

    def peak_mb(self):
        tot = 0
        for p in self.ps:
            try:
                for line in open(f"/proc/{p.pid}/status"):
                    if line.startswith("VmHWM"):
                        tot += int(line.split()[1]) / 1024
            except Exception:
                pass
        return round(tot, 1)

    def cpu_s(self):
        return round(self._cpu() - self.cpu0, 2)


def pids_matching(pattern):
    r = sh("pgrep", "-f", pattern, check=False)
    return [int(x) for x in r.stdout.split()]


def yamcs_up(data):
    sh("pkill", "-f", "org.yamcs.YamcsServer", check=False)
    time.sleep(2)
    shutil.rmtree("/tmp/yamcs-data", ignore_errors=True)
    lg = open(os.path.join(WORK, "yamcs.log"), "w")
    p = subprocess.Popen([os.path.join(TESTBED, "stacks", "yamcs", "run.sh"), os.path.abspath(data)], stdout=lg,
                         stderr=subprocess.STDOUT, start_new_session=True)
    import requests
    for _ in range(120):
        try:
            if requests.get("http://localhost:8090/api/instances/testbed", timeout=2).json().get("state") == "RUNNING":
                return p
        except Exception:
            pass
        time.sleep(1)
    raise RuntimeError("Yamcs did not start")


def gds_up(stats, emit_log):
    sh("pkill", "-f", "fprime-gds", check=False)
    sh("pkill", "-f", "fprime_gds", check=False)
    time.sleep(2)
    lg = open(os.path.join(WORK, "gds.out"), "w")
    env = dict(os.environ, FRONTDOOR_STATS=stats, FRONTDOOR_EMIT_LOG=emit_log)
    p = subprocess.Popen([os.path.join(HERE, "fprime_gds.sh"), WORK, os.path.join(WORK, "fplogs")], stdout=lg,
                         stderr=subprocess.STDOUT, start_new_session=True, env=env)
    import requests
    for _ in range(60):
        try:
            requests.get("http://127.0.0.1:9465/metrics", timeout=1)
            time.sleep(3)
            return p
        except Exception:
            time.sleep(1)
    raise RuntimeError("GDS plugin did not start")


def stop_group(p):
    try:
        os.killpg(p.pid, signal.SIGINT)
        p.wait(30)
    except Exception:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except Exception:
            pass


# ------------------------------------------------------------------------------------------------- latency
def latency(send_npz, emit_npz):
    """Seconds from the spacecraft handing a packet to the socket to the connector producing its frame."""
    if not (os.path.exists(send_npz) and os.path.exists(emit_npz)):
        return None
    s, e = np.load(send_npz), np.load(emit_npz)
    ks = s["packet"].astype(np.int64) * (1 << 48) + s["scet"]
    ke = e["packet"].astype(np.int64) * (1 << 48) + e["scet"]
    o = np.argsort(ke, kind="stable")
    ke, te = ke[o], e["t"][o]
    i = np.searchsorted(ke, ks)
    ok = (i < len(ke))
    ok[ok] = ke[i[ok]] == ks[ok]
    d = te[i[ok]] - s["t"][ok]
    if not len(d):
        return None
    return dict(matched=int(ok.sum()), sent=int(len(ks)), p50_ms=round(float(np.percentile(d, 50)) * 1000, 2),
                p95_ms=round(float(np.percentile(d, 95)) * 1000, 2), p99_ms=round(float(np.percentile(d, 99)) * 1000, 2),
                max_ms=round(float(d.max()) * 1000, 2))


# ------------------------------------------------------------------------------------------------- one run
def frontdoor_cli(*args):
    return [sys.executable, "-m", "frontdoor", *args]


def run(a):
    from lakehouse_testbed import feed, faults, stream
    from lakehouse_testbed.generate import load_manifest
    from lakehouse_testbed.model import Spacecraft
    from lakehouse_testbed.native import write_front_door_files
    from lakehouse_testbed.scale import Scale
    from testbed_adapter import TelemetryLakehouse
    from frontdoor.contract import Registry

    os.makedirs(WORK, exist_ok=True)
    data = os.path.abspath(a.data)
    man = load_manifest(data)
    sc = Spacecraft(Scale(**man["scale"]))
    t_start, t_end = sc.scale.start_ms, sc.scale.end_ms
    profile = "replay" if a.scenario == "replay-paced" else "clean"
    pace = "asap" if a.scenario == "clean-asap" else a.pace
    src = a.connector
    tag = f"{src}-{a.scenario}" + (f"-dump{int(a.dump_rows_per_s)}" if a.dump_rows_per_s else "")
    res = dict(run=tag, connector=src, scenario=a.scenario, profile=profile, pace=pace, data=os.path.basename(data),
               rows_expected=sum(f["rows"] for f in man["files"] if f["path"].startswith("telemetry/")),
               flush_s=a.flush_s, started=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    paths = write_front_door_files(pq.read_table(os.path.join(data, "dictionary.parquet")), WORK)
    reg_path = os.path.join(WORK, f"registry-{src}.json")
    send_log = os.path.join(WORK, f"{tag}-send.npz")
    emit_log = os.path.join(WORK, f"{tag}-emit.npz")
    stats_path = os.path.join(WORK, f"{tag}-connector.json")
    for p in (send_log, emit_log, stats_path):
        if os.path.exists(p):
            os.unlink(p)
    con_args = {"synthetic": ["--data", data, "--profile", profile, "--pace", pace],
                "yamcs": [],
                "fprime": ["--fprime-dictionary", paths["fprime"], "--fprime-calibration", paths["fprime_calibration"],
                           "--recv-bin", os.path.join(WORK, "fplogs", "recv.bin")]}[src]

    log(tag, "fresh lake")
    fresh_lake(a.flush_s)
    fd = None
    if src == "yamcs":
        fd = yamcs_up(data)
    # FD2: the registry from the front door's own dictionary, then the layouts it implies
    t = time.time()
    r = sh(*frontdoor_cli("registry", "--connector", src, *con_args, "--lake-dictionary",
                          os.path.join(data, "dictionary.parquet"), "--out", reg_path), env=dict(os.environ, PYTHONPATH="lake"))
    res["registry"] = json.loads(r.stdout.strip().splitlines()[-1])
    r = sh(*frontdoor_cli("dictionary", "--connector", src, *con_args, "--registry", reg_path, "--compare",
                          os.path.join(data, "dictionary.parquet")), env=dict(os.environ, PYTHONPATH="lake"))
    d = json.loads(r.stdout)
    res["dictionary"] = dict(layouts=len(d["layouts"]), layouts_match=d["all_match"], unmapped=len(d["unmapped"]),
                             seconds=round(time.time() - t, 2))
    if src == "fprime":
        fd = gds_up(stats_path, emit_log)

    ad = TelemetryLakehouse(read="catalog")
    ad.setup(data, man)
    writer = start_writer(src, a.flush_s)

    # FD3: the connector, then the spacecraft (or, for synthetic, the connector is the spacecraft)
    env = dict(os.environ, PYTHONPATH="lake")
    con = None
    if src in ("synthetic", "yamcs"):
        con = subprocess.Popen(frontdoor_cli("realtime", "--connector", src, *con_args, "--registry", reg_path,
                                             "--metrics-port", "9464", "--emit-log", emit_log, "--stats", stats_path,
                                             "--idle-exit-s", str(a.idle_s)), cwd=ROOT, env=env,
                               stdout=open(os.path.join(WORK, f"{tag}-connector.log"), "w"), stderr=subprocess.STDOUT)
        time.sleep(4)
    fd_pids = {"yamcs": pids_matching("org.yamcs.YamcsServer"), "fprime": pids_matching("fprime-gds"),
               "synthetic": []}[src]
    p_fd = Proc(fd_pids)
    p_con = Proc([con.pid] if con else [])
    feed_res = None
    t_feed = time.time()
    if src != "synthetic":
        sink = feed.CcsdsTcpSink(port=10015, log_path=send_log) if src == "yamcs" else \
            feed.FprimeTcpSink(port=50000, log_path=send_log)
        pacer = feed.Pacer(pace, points_per_second=len(sc.channels))
        log(tag, f"feeding {profile} at {pace} through {sink.name}")
        fr = feed.run(sc, stream.deliveries(sc, profile, step_ms=pacer.step_ms()), sink, pacer)
        sink.close()                         # the GDS serves one spacecraft connection at a time: free it for the dump
        feed_res = {k: fr[k] for k in ("rows", "frames", "send_seconds", "flushed_seconds", "rows_per_s")}
        res["feed"] = feed_res
    # wait for the connector to go idle
    if con:
        con.wait(a.timeout)
        st = json.load(open(stats_path))
    else:
        st, last, since = {}, None, time.time()
        while time.time() - since < a.idle_s:
            time.sleep(1)
            try:
                st = json.load(open(stats_path))
            except Exception:
                continue
            if st.get("samples_in") != last:
                last, since = st.get("samples_in"), time.time()
        st["active_s"] = (st.get("last_emit_unix", 0) - (st.get("first_sample_unix") or 0)) or None
        st["samples_per_s"] = st["samples_in"] / st["active_s"] if st.get("active_s") else None
    res["connector"] = {k: st.get(k) for k in ("samples_in", "frames_out", "rows_out", "unmapped_parameters",
                                               "incomplete_samples", "samples_per_s", "active_s", "yamcs_ws_closed",
                                               "yamcs_deliveries", "fprime_incomplete_packets",
                                               "cpu_s", "peak_rss_mb")}
    res["connector"]["wall_from_feed_s"] = round(st.get("last_emit_unix", t_feed) - t_feed, 2)
    res["frontdoor_proc"] = dict(cpu_s=p_fd.cpu_s(), peak_mb=p_fd.peak_mb())
    if src == "yamcs":
        res["latency"] = latency(send_log, emit_log)
    n = wait_settled(ad, quiet_s=a.flush_s + 8)
    res["lake_rows_realtime"] = n
    key = os.path.join(data, "answers") if profile == "clean" else os.path.join(data, "answers", "realtime", profile)
    res["check_realtime"] = check(ad, data, key)
    log(tag, f"realtime: {res['connector']['rows_out']:,} rows out, lake {n:,}; "
             f"check {res['check_realtime']['passed']}/10")

    if a.scenario == "replay-paced":
        # the dump: what the realtime link missed, sent again by the spacecraft
        if src in ("yamcs", "fprime"):
            port = 10016 if src == "yamcs" else 50000
            dsink = feed.CcsdsTcpSink(port=port) if src == "yamcs" else feed.FprimeTcpSink(port=port)
            dsink.start(sc)
            rows = 0
            td = time.time()
            for x0, x1, _ in faults.replay_intervals(sc.scale, faults.profile(profile)):
                fl = [f for p in sorted(sc.packets) for f in stream.packet_frames(sc, p, x0, x1)]
                if not a.dump_rows_per_s:
                    dsink.send_frames(fl)
                    rows += sum(len(f) * len(f.cids) for f in fl)
                    continue
                for f in fl:                      # paced dump: 100 frames at a time
                    for i in range(0, len(f), 100):
                        part = f.take(np.arange(i, min(i + 100, len(f))))
                        dsink.send_frames([part])
                        rows += len(part) * len(part.cids)
                        due = td + rows / a.dump_rows_per_s
                        if due > time.time():
                            time.sleep(due - time.time())
            dsink.finish()
            dsink.close()
            res["dump"] = dict(rows=rows, link="tm_dump" if src == "yamcs" else "same downlink",
                               rows_per_s_target=a.dump_rows_per_s, seconds=round(time.time() - td, 2))
            time.sleep(5)
            n2 = wait_settled(ad, quiet_s=a.flush_s + 8)
            res["lake_rows_after_dump"] = n2
            res["check_after_dump"] = check(ad, data, key)

    if src == "fprime":
        stop_group(fd)                       # the plugin flushes and writes its emit log at exit; recv.bin is closed
        time.sleep(2)
        fd = None
        res["latency"] = latency(send_log, emit_log)
    # FD4: the front door's record of truth, as batch files, through the landing path
    land = os.path.join(WORK, "landing", tag)
    shutil.rmtree(land, ignore_errors=True)
    exp_stats = os.path.join(WORK, f"{tag}-export.json")
    pexp = Proc(pids_matching("org.yamcs.YamcsServer")) if src == "yamcs" else None
    r = sh(*frontdoor_cli("export", "--connector", src, *con_args, "--registry", reg_path, "--landing", land,
                          "--t0-ms", str(t_start), "--t1-ms", str(t_end), "--every-s", "3600", "--stats", exp_stats),
           env=env)
    ex = json.load(open(exp_stats))
    res["export"] = {k: ex[k] for k in ("files", "rows", "seconds", "rebuild_s", "rows_per_s")}
    if pexp:
        res["export"]["frontdoor_cpu_s"] = pexp.cpu_s()
    files = sorted(glob.glob(os.path.join(land, src, "*.parquet")))
    reg = Registry.load(reg_path)

    def land_all():
        t = time.time()
        um = 0
        for f in files:
            um += ad.ingest_fd4(f, reg)["unmapped_rows"]
        return round(time.time() - t, 2), um
    if a.scenario in ("replay-paced", "clean-paced"):
        sec, um = land_all()
        res["landing"] = dict(seconds=sec, unmapped_rows=um, mode="realtime then files (dedup)")
        res["check_both"] = check(ad, data, os.path.join(data, "answers"))
        log(tag, f"realtime + files: check {res['check_both']['passed']}/10")
    if a.scenario == "clean-asap":
        ad.close()
        sh("docker", "rm", "-f", writer, check=False)
        fresh_lake(a.flush_s)
        ad = TelemetryLakehouse(read="catalog")
        ad.setup(data, man)
        sec, um = land_all()
        res["landing"] = dict(seconds=sec, unmapped_rows=um, mode="files alone")
        res["check_files_alone"] = check(ad, data, os.path.join(data, "answers"))
        log(tag, f"files alone: check {res['check_files_alone']['passed']}/10")
    res["lake_rows_final"] = lake_rows(ad)
    res["stats"] = ad.stats()
    ad.close()
    sh("docker", "rm", "-f", writer, check=False)
    if fd:
        stop_group(fd)
    if src == "yamcs":
        sh("pkill", "-f", "org.yamcs.YamcsServer", check=False)
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "a") as f:
        f.write(json.dumps(res) + "\n")
    log(tag, "done")
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True)
    ap.add_argument("--connector", required=True, choices=["synthetic", "yamcs", "fprime"])
    ap.add_argument("--scenario", required=True, choices=["clean-paced", "replay-paced", "clean-asap"])
    ap.add_argument("--pace", default="speed:100")
    ap.add_argument("--flush-s", type=int, default=10)
    ap.add_argument("--dump-rows-per-s", type=float, help="replay-paced: pace the dump (default: as fast as possible)")
    ap.add_argument("--idle-s", type=float, default=20)
    ap.add_argument("--timeout", type=float, default=3600)
    ap.add_argument("--out", default="results/d4/runs.jsonl")
    a = ap.parse_args()
    run(a)


if __name__ == "__main__":
    main()
