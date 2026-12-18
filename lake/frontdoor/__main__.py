"""python -m frontdoor <command> --connector {synthetic,yamcs,fprime} [connector options]

    registry    match the front door's native names to the lake dictionary; write <source> registry JSON
    dictionary  print the 0008 layouts the connector would publish (and compare layout ids with --compare)
    realtime    publish layouts, then stream decoded samples as typed frames to tlm.<source>.rt (FD3) with FD5
                counters on --metrics-port; stops after --idle-exit-s without data (demo automation) or on Ctrl-C
    export      write FD4 batch files for [--t0-ms, --t1-ms), one per --every-s of scet, into --landing/<source>/

F Prime's realtime path runs inside the GDS's data-handler process instead (fprime.py, FRONTDOOR_* variables).
SYNTHETIC DATA ONLY in this repository.
"""
import argparse
import json
import signal
import sys
import threading
import time

from .contract import Registry
from .emitter import Emitter


def make_connector(a):
    if a.connector == "synthetic":
        from .synthetic import SyntheticConnector
        return SyntheticConnector(a.data, profile=a.profile, pace=a.pace, t0_ms=a.t0_ms, t1_ms=a.t1_ms)
    if a.connector == "yamcs":
        from .yamcs import YamcsConnector
        return YamcsConnector(a.yamcs, a.instance)
    if a.connector == "fprime":
        from .fprime import FprimeConnector
        return FprimeConnector(a.fprime_dictionary, a.fprime_calibration, recv_bin=a.recv_bin)
    raise SystemExit(f"unknown connector {a.connector}")


def lake_rows(path):
    import pyarrow.parquet as pq
    return [r for r in pq.read_table(path).to_pylist() if r.get("dict_version", 1) == 1]


def main(argv=None):
    ap = argparse.ArgumentParser(prog="frontdoor", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["registry", "dictionary", "realtime", "export"])
    ap.add_argument("--connector", required=True, choices=["synthetic", "yamcs", "fprime"])
    ap.add_argument("--source", help="source id (FD1); default: the connector name")
    ap.add_argument("--registry", help="registry JSON (from the registry command)")
    ap.add_argument("--lake-dictionary", help="the lake's channel dictionary as Parquet (registry, --compare)")
    ap.add_argument("--out", help="registry: where to write the JSON")
    ap.add_argument("--compare", help="dictionary: a dictionary Parquet whose layouts must have the same ids")
    ap.add_argument("--kafka")
    ap.add_argument("--landing")
    ap.add_argument("--metrics-port", type=int)
    ap.add_argument("--emit-log", help="npz of (packet, scet, emit time) for added-latency measurements")
    ap.add_argument("--idle-exit-s", type=float, help="realtime: stop this long after the last sample")
    ap.add_argument("--stats", help="realtime/export: write a JSON summary here")
    ap.add_argument("--t0-ms", type=int)
    ap.add_argument("--t1-ms", type=int)
    ap.add_argument("--every-s", type=int, default=3600, help="export: scet seconds per batch file")
    ap.add_argument("--no-rebuild", action="store_true", help="yamcs export: skip the Parameter Archive rebuild")
    # connector options
    ap.add_argument("--data", help="synthetic: testbed dataset directory")
    ap.add_argument("--profile", default="clean")
    ap.add_argument("--pace", default="asap")
    ap.add_argument("--yamcs", default="localhost:8090")
    ap.add_argument("--instance", default="testbed")
    ap.add_argument("--fprime-dictionary")
    ap.add_argument("--fprime-calibration")
    ap.add_argument("--recv-bin")
    a = ap.parse_args(argv)
    source = a.source or a.connector
    con = make_connector(a)

    if a.command == "registry":
        chans = con.dictionary()
        reg = Registry.match(source, [c.name for c in chans], lake_rows(a.lake_dictionary))
        reg.save(a.out)
        print(json.dumps(dict(source=source, native=len(chans), mapped=len(reg.map), unmatched=reg.unmatched)))
        return
    reg = Registry.load(a.registry)
    em = Emitter(source, reg, kafka=a.kafka, landing=a.landing, emit_log=a.emit_log)

    if a.command == "dictionary":
        lays = em.layouts_for(con.dictionary())
        out = {"source": source, "layouts": {p: l.layout_id for p, l in sorted(lays.items())},
               "unmapped": em.unmapped}
        if a.compare:
            from lakecore import frames
            ref = frames.layouts_from_dictionary(lake_rows(a.compare), 1)
            out["match"] = {p: ref[p].layout_id == l.layout_id for p, l in lays.items() if p in ref}
            out["all_match"] = len(out["match"]) == len(ref) and all(out["match"].values())
        print(json.dumps(out, indent=1))
        return

    if a.command == "realtime":
        t0 = time.time()
        em.publish_dictionary(con.dictionary())
        if a.metrics_port:
            em.serve_metrics(a.metrics_port, con.health)
        stop = threading.Event()
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        first = [None]

        def sink(s):
            if first[0] is None:
                first[0] = time.time()
            em.emit(s)
        th = threading.Thread(target=con.realtime, args=(sink, stop), daemon=True)
        th.start()
        try:
            while th.is_alive():
                time.sleep(0.5)
                idle = time.time() - (em.c["last_emit_unix"] or time.time())
                if a.idle_exit_s and em.c["last_emit_unix"] and idle > a.idle_exit_s:
                    stop.set()
                    break
        except KeyboardInterrupt:
            stop.set()
        th.join(5)
        em.close()
        st = dict(source=source, connector=a.connector, **em.c, **con.health(), first_sample_unix=first[0],
                  started_unix=t0, active_s=(em.c["last_emit_unix"] - first[0]) if first[0] else None)
        st["samples_per_s"] = st["samples_in"] / st["active_s"] if st["active_s"] else None
        import resource
        ru = resource.getrusage(resource.RUSAGE_SELF)
        st.update(cpu_s=round(ru.ru_utime + ru.ru_stime, 2), peak_rss_mb=round(ru.ru_maxrss / 1024, 1))
        print(json.dumps(st))
        if a.stats:
            with open(a.stats, "w") as f:
                json.dump(st, f, indent=1)
        return

    if a.command == "export":
        con.dictionary()
        em.layouts_for(con.dictionary())
        res = []
        t_all = time.time()
        step = a.every_s * 1000
        if a.connector == "yamcs" and not a.no_rebuild:
            tr = time.time()
            con.rebuild(a.t0_ms, a.t1_ms)
            rebuild_s = time.time() - tr
        else:
            rebuild_s = 0.0
        for s0 in range(a.t0_ms, a.t1_ms, step):
            s1 = min(s0 + step, a.t1_ms)
            t = time.time()
            kw = {"rebuild": False} if a.connector == "yamcs" else {}
            path, man = em.write_interval(s0, s1, con.interval(s0, s1, **kw))
            res.append(dict(path=path, rows=man["rows"], seconds=round(time.time() - t, 3)))
        tot = sum(r["rows"] for r in res)
        el = time.time() - t_all
        st = dict(source=source, connector=a.connector, files=len(res), rows=tot, seconds=round(el, 3),
                  rebuild_s=round(rebuild_s, 3), rows_per_s=round(tot / (el - rebuild_s)) if el > rebuild_s else None,
                  per_file=res)
        print(json.dumps({k: v for k, v in st.items() if k != "per_file"}))
        if a.stats:
            with open(a.stats, "w") as f:
                json.dump(st, f, indent=1)


if __name__ == "__main__":
    sys.exit(main())
