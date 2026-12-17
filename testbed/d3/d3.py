"""Demo D3: parallel DuckDB workers against one lake. SYNTHETIC DATA ONLY.

The same job run by 1 worker and by N worker processes on one host, each worker its own DuckDB process attached to
the same DuckLake catalog (PostgreSQL) and store (Versity), as separate services or cron jobs would be. Jobs:

  close     history backfill: lakectl close-day for every day of a testbed dataset, days dealt round-robin
  close-short  the same backfill with the commit moved to the end and kept short (prototype in this file)
  reprocess the same over a lake that already holds the days (force: the designed reprocess-in-place path)
  dbt       dbt backfill of the derived and detection models, one day slice per dbt process (var backfill_from/to)
  scan      Q05 and Q09 over the static keys, days dealt to N readers, partial results merged and checked
  q01       C concurrent clients each running Q01 (one channel, 6 h) in a loop

Every worker is a separate OS process (multiprocessing spawn, or a dbt subprocess). The parent samples each worker's
RSS (psutil, process tree) and the containers' CPU and memory (docker stats) while the job runs, and writes one JSON
result per run. Run from the host with the D0 stack up (docs/testbed.md):

    PYTHONPATH=lake python testbed/d3/d3.py close --data ../data/month-s0 --workers 4 --threads 1 --out results/d3
"""
import argparse
import datetime as dt
import glob
import json
import multiprocessing as mp
import os
import platform
import queue
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, os.path.join(REPO, "lake"))


# ------------------------------------------------------------------------------------------------ helpers
def day_files(data_dir):
    files = sorted(glob.glob(os.path.join(os.path.abspath(data_dir), "telemetry", "date=*", "*.parquet")))
    out = {}
    for f in files:
        out.setdefault(dt.date.fromisoformat(f.split("date=")[1][:10]), []).append(f)
    return out


def deal(items, n):
    """Round-robin: worker i gets items i, i+n, ... (neighbouring days go to different workers)."""
    return [items[i::n] for i in range(n)]


def slices(items, n):
    """Contiguous slices of near-equal length (for dbt: one day range per process)."""
    k, r = divmod(len(items), n)
    out, i = [], 0
    for w in range(n):
        j = i + k + (1 if w < r else 0)
        out.append(items[i:j])
        i = j
    return out


def is_conflict(e):
    s = str(e).lower()
    return "conflict" in s or "failed to commit" in s


class Sampler(threading.Thread):
    """Peak RSS per worker pid (with its children) and docker stats for the stack's containers, until stopped."""

    def __init__(self, period=0.25, docker_period=3.0):
        super().__init__(daemon=True)
        self.pids, self.peak, self.period, self.docker_period = {}, {}, period, docker_period
        self.sys_used_peak, self.docker, self.cpu = 0, [], []
        self._stop = threading.Event()

    def watch(self, name, pid):
        self.pids[name] = pid

    def run(self):
        import psutil
        threading.Thread(target=self._docker, daemon=True).start()
        psutil.cpu_percent()
        while not self._stop.is_set():
            for name, pid in list(self.pids.items()):
                try:
                    p = psutil.Process(pid)
                    rss = p.memory_info().rss + sum(c.memory_info().rss for c in p.children(recursive=True))
                    self.peak[name] = max(self.peak.get(name, 0), rss)
                except psutil.Error:
                    pass
            vm = psutil.virtual_memory()
            self.sys_used_peak = max(self.sys_used_peak, vm.total - vm.available)
            self._stop.wait(self.period)
            self.cpu.append(psutil.cpu_percent())

    def _docker(self):
        while not self._stop.is_set():
            try:
                p = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"], capture_output=True,
                                   text=True, timeout=30)
                snap = {}
                for line in p.stdout.splitlines():
                    j = json.loads(line)
                    if "telemetry-lakehouse" in j["Name"]:
                        n = j["Name"].replace("telemetry-lakehouse-", "").rsplit("-", 1)[0]
                        snap[n] = dict(cpu=float(j["CPUPerc"].rstrip("%")), mem=j["MemUsage"].split(" / ")[0])
                self.docker.append(dict(t=time.time(), **snap))
            except Exception:
                pass
            self._stop.wait(self.docker_period)

    def stop(self):
        self._stop.set()

    def summary(self):
        out = dict(rss_peak_mb={k: round(v / 2**20) for k, v in sorted(self.peak.items())},
                   host_used_peak_gb=round(self.sys_used_peak / 2**30, 2),
                   host_cpu_pct_mean=round(sum(self.cpu) / len(self.cpu), 1) if self.cpu else None)
        for svc in ("postgres", "versity", "apache"):
            cpus = [s[svc]["cpu"] for s in self.docker if svc in s]
            if cpus:
                out[f"{svc}_cpu_pct_max"] = max(cpus)
                out[f"{svc}_cpu_pct_mean"] = round(sum(cpus) / len(cpus), 1)
        return out


def run_procs(target, arglists):
    """Start one spawn process per arglist, sample them, return (wall_s, [worker results], sampler summary)."""
    ctx = mp.get_context("spawn")
    q = ctx.Queue()
    s = Sampler()
    s.start()
    t = time.time()
    ps = []
    for i, a in enumerate(arglists):
        p = ctx.Process(target=target, args=(i, q, *a))
        p.start()
        s.watch(f"w{i}", p.pid)
        ps.append(p)
    res = []
    while len(res) < len(ps):
        try:
            res.append(q.get(timeout=1))
        except queue.Empty:
            dead = [p for p in ps if not p.is_alive() and p.exitcode not in (0, None)]
            if dead and len(res) + len(dead) >= len(ps):
                res += [dict(worker=None, error=f"exit code {p.exitcode}") for p in dead]
                break
    for p in ps:
        p.join()
    wall = time.time() - t
    s.stop()
    return wall, sorted(res, key=lambda r: (r.get("worker") is None, r.get("worker") or 0)), s.summary()


def pin(wid):
    """D3_PIN="0,1,2": pin worker i (and every thread it starts) to one of these CPUs, before DuckDB starts threads.
    With the stack's containers pinned to the other CPUs, N pinned workers stand in for N one-core hosts."""
    cpus = os.environ.get("D3_PIN")
    if cpus:
        lst = [int(x) for x in cpus.split(",")]
        os.sched_setaffinity(0, {lst[wid % len(lst)]})


def configure(c, threads, memory_limit):
    if threads:
        c.execute(f"SET threads = {int(threads)}")
    if memory_limit:
        c.execute(f"SET memory_limit = '{memory_limit}'")
        c.execute("SET temp_directory = '/tmp/d3-spill'")


# ------------------------------------------------------------------------------------------------ close / reprocess
def close_worker(wid, q, days, files, threads, memory_limit, max_retries):
    """lakectl close-day for each assigned day; a commit that loses a DuckLake conflict is rolled back and retried."""
    pin(wid)
    try:
        from lakectl.__main__ import writer, close_day, load_dict_from_lake
        from testbed_adapter import replay_sql
        c = writer()
        configure(c, threads, memory_limit)
        load_dict_from_lake(c)
        per_day, conflicts, errors, wasted = [], 0, [], 0.0
        t0 = time.time()
        for d in days:
            for attempt in range(max_retries + 1):
                td = time.time()
                try:
                    close_day(c, d, force=True, replay_sql=replay_sql(files[d]))
                    per_day.append(dict(day=str(d), s=round(time.time() - td, 3), attempts=attempt + 1))
                    break
                except Exception as e:
                    try:
                        c.execute("ROLLBACK")
                    except Exception:
                        pass
                    if is_conflict(e) and attempt < max_retries:
                        conflicts += 1
                        wasted += time.time() - td
                        errors.append(str(e)[:300])
                        time.sleep(min(5.0, 0.2 * 2 ** attempt))
                        continue
                    raise
        q.put(dict(worker=wid, days=len(days), seconds=round(time.time() - t0, 3), conflicts=conflicts,
                   wasted_s=round(wasted, 2), conflict_samples=errors[:3], per_day=per_day))
    except Exception as e:
        q.put(dict(worker=wid, error=f"{type(e).__name__}: {str(e)[:500]}"))


def close_day_short(c, day, replay_sql, max_retries, per_packet=False):
    """Prototype, not in lakectl: the same close-day for a day the lake does not hold yet (a backfill), reordered so
    the commit is short. Day rows, day x packet files, rollups and the static-key check all happen before BEGIN; the
    transaction only registers the files and appends one day_state row (no DELETE, so it cannot conflict with another
    worker's commit except on a snapshot race, which is retried). Returns the number of commit retries."""
    from lakectl.__main__ import PARQUET, write_rollups, AUTHOR
    from lakecore import catalog, config, keys
    have = c.execute("SELECT count(*) FROM lake.ops.day_state WHERE dataset = ? AND day = ?", [config.DATASET, day]).fetchall()[0][0]
    if have:
        raise RuntimeError(f"{day} is already in day_state; the short-commit prototype only backfills new days")
    if per_packet:
        # One packet at a time: dedup partitions by (channel_id, scet) and a channel belongs to one packet, so this
        # gives the same files; memory is bounded by the largest packet instead of the whole day. Rollups are then
        # computed from the day x packet files just written.
        packets = [r[0] for r in c.execute("SELECT DISTINCT packet FROM sim_dict ORDER BY 1").fetchall()]
        paths, n = [], 0
        for p in packets:
            c.execute(f"""CREATE OR REPLACE TEMP TABLE day_rows AS
              SELECT u.*, d.packet FROM (SELECT * EXCLUDE (packet) FROM ({replay_sql}) WHERE packet = {p}) u
              JOIN sim_dict d USING (channel_id)
              QUALIFY row_number() OVER (PARTITION BY channel_id, scet ORDER BY src DESC, loaded_at DESC) = 1""")
            m = c.execute("SELECT count(*) FROM day_rows").fetchall()[0][0]
            if not m:
                continue
            k = keys.day_key(day, p)
            c.execute(f"COPY (SELECT * EXCLUDE (packet) FROM day_rows ORDER BY channel_id, scet) TO '{k}' ({PARQUET})")
            paths.append(k)
            n += m
        c.execute("DROP TABLE day_rows")
        k60, k1h = write_rollups(c, f"read_parquet({paths!r})", day)
    else:
        c.execute(f"CREATE OR REPLACE TEMP TABLE rp AS {replay_sql}")
        c.execute("""CREATE OR REPLACE TEMP TABLE day_rows AS
          SELECT u.*, d.packet FROM (SELECT * EXCLUDE (packet) FROM rp) u JOIN sim_dict d USING (channel_id)
          QUALIFY row_number() OVER (PARTITION BY channel_id, scet ORDER BY src DESC, loaded_at DESC) = 1""")
        n = c.execute("SELECT count(*) FROM day_rows").fetchall()[0][0]
        packets = [r[0] for r in c.execute("SELECT DISTINCT packet FROM day_rows ORDER BY 1").fetchall()]
        paths = []
        for p in packets:
            k = keys.day_key(day, p)
            c.execute(f"COPY (SELECT * EXCLUDE (packet) FROM day_rows WHERE packet = {p} ORDER BY channel_id, scet) TO '{k}' ({PARQUET})")
            paths.append(k)
        k60, k1h = write_rollups(c, "day_rows", day)
    got = c.execute(f"SELECT count(*) FROM read_parquet({paths!r})").fetchall()[0][0]     # lakectl verify, before the commit
    if got != n:
        raise RuntimeError(f"verify {day}: static keys hold {got} rows, expected {n}")
    for attempt in range(max_retries + 1):
        try:
            c.execute("BEGIN")
            catalog.commit_message(c, AUTHOR, f"close day {day}: {len(paths)} day x packet files, {n} rows (d3 short commit)")
            for k in paths:
                catalog.register(c, k)
            catalog.register(c, k60, "rollup_60s")
            catalog.register(c, k1h, "rollup_1h")
            c.execute("INSERT INTO lake.ops.day_state VALUES (?, ?, 'verified', ?, ?, now())", [config.DATASET, day, len(paths), n])
            c.execute("COMMIT")
            return attempt
        except Exception as e:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            if not is_conflict(e) or attempt == max_retries:
                raise
            time.sleep(min(2.0, 0.05 * 2 ** attempt))


def close_short_worker(wid, q, days, files, threads, memory_limit, max_retries, per_packet=False):
    pin(wid)
    try:
        from lakectl.__main__ import writer, load_dict_from_lake
        from testbed_adapter import replay_sql
        c = writer()
        configure(c, threads, memory_limit)
        load_dict_from_lake(c)
        per_day, conflicts = [], 0
        t0 = time.time()
        for d in days:
            td = time.time()
            r = close_day_short(c, d, replay_sql(files[d]), max_retries, per_packet)
            conflicts += r
            per_day.append(dict(day=str(d), s=round(time.time() - td, 3), commit_retries=r))
        q.put(dict(worker=wid, days=len(days), seconds=round(time.time() - t0, 3), conflicts=conflicts, per_day=per_day))
    except Exception as e:
        q.put(dict(worker=wid, error=f"{type(e).__name__}: {str(e)[:500]}"))


def prepare_reference(data_dir):
    """Testbed dictionary and contact plan into the lake, once, before any worker starts (the adapter's own step)."""
    from testbed_adapter import TelemetryLakehouse
    ad = TelemetryLakehouse()
    c = ad._writer()
    ad._replace_reference(c, data_dir)
    ad.close()


def lake_counts():
    from lakectl.__main__ import writer
    c = writer()
    rows = c.execute("SELECT count(*) FROM lake.tlm.telemetry").fetchall()[0][0]
    files = c.execute("""SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file
                         WHERE end_snapshot IS NULL AND path LIKE '%/telemetry/%'""").fetchall()[0][0]
    snaps = c.execute("SELECT count(*) FROM __ducklake_metadata_lake.ducklake_snapshot").fetchall()[0][0]
    states = dict(c.execute("SELECT state, count(*) FROM lake.ops.day_state GROUP BY 1").fetchall())
    c.close()
    return dict(lake_rows=rows, telemetry_files=files, snapshots=snaps, day_states=states)


def job_close(a, reprocess=False, short=False):
    files = day_files(a.data)
    days = sorted(files)[: a.days] if a.days else sorted(files)
    if not reprocess:
        before = lake_counts()
        if before["lake_rows"]:
            sys.exit(f"close needs an empty lake (has {before['lake_rows']:,} rows): ./lake.sh reset && ./lake.sh d0-up")
        prepare_reference(a.data)
    sub = {d: files[d] for d in days}
    extra = (a.per_packet,) if short else ()
    wall, res, samp = run_procs(close_short_worker if short else close_worker,
                                [(ds, sub, a.threads, a.memory_limit, a.max_retries, *extra) for ds in deal(days, a.workers)])
    after = lake_counts()
    with open(os.path.join(a.data, "manifest.json")) as f:
        man = json.load(f)
    rows_expected = sum(x["rows"] for x in man["files"] if x["path"].startswith("telemetry/")
                        and dt.date.fromisoformat(x["path"].split("date=")[1][:10]) in sub)
    ok = after["lake_rows"] == rows_expected and not any("error" in r for r in res)
    return dict(days=len(days), rows=rows_expected, wall_s=round(wall, 2), rows_per_s=round(rows_expected / wall),
                correct=ok, conflicts=sum(r.get("conflicts", 0) for r in res),
                wasted_s=round(sum(r.get("wasted_s", 0) for r in res), 1), workers_out=res, **after, **samp)


# ------------------------------------------------------------------------------------------------ scan
Q05_PART = """
WITH a AS (
  SELECT d.name,
         CASE WHEN d.type = 'STATUS' THEN coalesce(d.state_alarm[t.dn + 1], 0)
              WHEN t.eu >= d.crit_hi OR t.eu <= d.crit_lo THEN 2
              WHEN t.eu >= d.warn_hi OR t.eu <= d.warn_lo THEN 1 ELSE 0 END AS alarm
  FROM telemetry t JOIN dictionary d USING (channel_id))
SELECT name, count(*) FILTER (alarm = 1) AS n_warn, count(*) FILTER (alarm = 2) AS n_crit FROM a GROUP BY name"""
Q05_MERGE = """SELECT name, sum(n_warn)::BIGINT AS n_warn, sum(n_crit)::BIGINT AS n_crit FROM parts GROUP BY name
HAVING sum(n_warn) + sum(n_crit) > 0 ORDER BY name"""


def scan_sql(qid):
    from lakehouse_testbed.adapters.duckdb_parquet import sql_text
    return Q05_PART if qid == "Q05" else sql_text("Q09").replace("::TIMESTAMPTZ", "")


def scan_worker(wid, q, qid, days, threads, memory_limit):
    """Read only this worker's days at their static keys (no catalog for telemetry), return the partial result."""
    pin(wid)
    try:
        import lakekit
        from lakecore import keys
        t0 = time.time()
        c = lakekit.connect(threads=threads)
        configure(c, None, memory_limit)
        pk = [r[0] for r in c.execute("SELECT DISTINCT packet FROM channels ORDER BY 1").fetchall()]
        fs = [keys.day_key(dt.date.fromisoformat(d), p) for d in days for p in pk]
        c.execute(f"CREATE OR REPLACE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu FROM read_parquet({fs!r})")
        c.execute("CREATE OR REPLACE VIEW dictionary AS SELECT * FROM channels")
        t_open = time.time() - t0
        t1 = time.time()
        tbl = c.sql(scan_sql(qid)).to_arrow_table()
        import pyarrow.ipc as ipc
        sink = f"/tmp/d3-part-{os.getpid()}.arrow"
        with ipc.new_file(sink, tbl.schema) as w:
            w.write_table(tbl)
        q.put(dict(worker=wid, days=len(days), open_s=round(t_open, 3), query_s=round(time.time() - t1, 3),
                   rows=tbl.num_rows, part=sink))
    except Exception as e:
        q.put(dict(worker=wid, error=f"{type(e).__name__}: {str(e)[:500]}"))


def job_scan(a):
    import duckdb
    import pyarrow as pa
    import pyarrow.ipc as ipc
    from lakehouse_testbed import answers
    from lakehouse_testbed.workload import QUERIES
    files = day_files(a.data)
    days = [str(d) for d in sorted(files)]
    out = {}
    for qid in a.queries.split(","):
        runs = []
        for rep in range(a.repeats):
            wall, res, samp = run_procs(scan_worker, [(qid, ds, a.threads, a.memory_limit) for ds in deal(days, a.workers)])
            if any("error" in r for r in res):
                runs.append(dict(wall_s=round(wall, 2), error=[r for r in res if "error" in r]))
                continue
            tm = time.time()
            parts = pa.concat_tables([ipc.open_file(r["part"]).read_all() for r in res])
            for r in res:
                os.remove(r["part"])
            if qid == "Q05":
                con = duckdb.connect()
                con.register("parts", parts)
                result = con.sql(Q05_MERGE).to_arrow_table()
            else:
                result = parts
            merge_s = time.time() - tm
            dcon = duckdb.connect()
            dcon.register("res", result)
            num = [f.name for f in result.schema if pa.types.is_floating(f.type)]
            exprs = ", ".join(f"round({n}, 6)" if n in num else n for n in result.schema.names)
            digest = str(dcon.sql(f"SELECT bit_xor(hash({exprs})) FROM res").fetchall()[0][0])   # 1 vs N must match
            ok, msg = (None, "no answer key")
            if os.path.exists(os.path.join(a.data, "answers", f"{qid}.parquet")):
                q = next(x for x in QUERIES if x.id == qid)
                ok, msg = answers.compare(answers.expected(a.data, qid), result, q.keys)
            runs.append(dict(rep=rep, wall_s=round(wall + merge_s, 3), merge_s=round(merge_s, 3), correct=ok, check=msg,
                             rows=result.num_rows, digest=digest,
                             worker_query_s=[r["query_s"] for r in res], worker_open_s=[r["open_s"] for r in res], **samp))
        out[qid] = runs
    return dict(days=len(days), scans=out)


# ------------------------------------------------------------------------------------------------ concurrent Q01
def q01_worker(wid, q, params, seconds, threads, start_at, t_hi_ms):
    """One analyst session: open lakekit once, then Q01 (telem(), static keys) in a loop until the time is up."""
    try:
        import random
        import lakekit
        c = lakekit.connect(threads=threads)
        cid = c.execute("SELECT channel_id FROM channels WHERE name = ?", [params["q01_channel"]]).fetchall()[0][0]
        span = params["q01_t1_ms"] - params["q01_t0_ms"]
        rnd = random.Random(wid)
        while time.time() < start_at:
            time.sleep(0.01)
        lat, n = [], 0
        end = start_at + seconds
        while time.time() < end:
            t0 = rnd.randrange(params["start_ms"], t_hi_ms - span, 1000)   # a different 6 h window each time
            ts = time.time()
            n += len(c.sql(f"SELECT scet, dn, eu FROM telem({cid}, epoch_ms({t0}), epoch_ms({t0 + span})) ORDER BY scet").fetchall())
            lat.append(time.time() - ts)
        q.put(dict(worker=wid, queries=len(lat), rows=n, lat=lat))
    except Exception as e:
        q.put(dict(worker=wid, error=f"{type(e).__name__}: {str(e)[:500]}"))


def job_q01(a):
    from lakehouse_testbed import answers
    P = answers.load_params(a.data)
    start_at = time.time() + 3 + 0.15 * a.clients         # every session opened before the clock starts
    wall, res, samp = run_procs(q01_worker, [(P, a.seconds, a.threads, start_at, P["end_ms"]) for _ in range(a.clients)])
    errs = [r for r in res if "error" in r]
    lat = sorted(x for r in res for x in r.get("lat", []))

    def pct(p):
        return round(lat[min(len(lat) - 1, int(p * len(lat)))] * 1000, 1) if lat else None
    return dict(clients=a.clients, seconds=a.seconds, queries=len(lat), qps=round(len(lat) / a.seconds, 1),
                p50_ms=pct(0.5), p95_ms=pct(0.95), p99_ms=pct(0.99), max_ms=pct(1.0), errors=errs[:3], **samp)


# ------------------------------------------------------------------------------------------------ dbt backfill
DBT_SELECT = "bus_power alarms det_outlier det_threshold det_trend_mk"
DBT_TABLES = ["derived.bus_power", "derived.alarms", "detect.det_outlier", "detect.det_threshold", "detect.det_trend_mk"]


def dbt_env(threads):
    env = dict(os.environ, PG_HOST="127.0.0.1", PG_PORT="5433", S3_ENDPOINT="127.0.0.1:7070",
               DBT_SEND_ANONYMOUS_USAGE_STATS="false")
    if threads:
        env["DUCKDB_THREADS"] = str(threads)
    return env


def dbt_cmd(day_slice, threads, target_dir, strategy=None):
    v = {"backfill_from": str(day_slice[0]), "backfill_to": str(day_slice[-1] + dt.timedelta(days=1))}
    if strategy:
        v["incremental_strategy"] = strategy
    cmd = ["dbt", "run", "--profiles-dir", ".", "--quiet", "-s", *DBT_SELECT.split(), "--vars", json.dumps(v),
           "--target-path", target_dir, "--log-path", target_dir + "/logs"]
    return cmd


def dbt_retry_script(cmd, target_dir, retries):
    """dbt run, then `dbt retry` (re-runs only the failed models) with backoff, as an orchestrator's retry would."""
    import shlex
    r = shlex.join(["dbt", "retry", "--profiles-dir", ".", "--quiet", "--target-path", target_dir,
                    "--log-path", target_dir + "/logs"])
    return ["bash", "-c", f"{shlex.join(cmd)} && exit 0; for i in $(seq 1 {retries}); do echo D3_RETRY $i; "
            f"sleep $(python3 -c 'import random; print(round(random.uniform(0.2, 1.0) * 2 ** min($i, 4), 2))'); "
            f"{r} && exit 0; done; exit 1"]


def table_digest():
    """Row count and an order-independent hash per backfilled table, to show 1 and N workers wrote the same rows."""
    from lakectl.__main__ import writer
    c = writer()
    out = {}
    for t in DBT_TABLES:
        try:
            n, h = c.execute(f"SELECT count(*), bit_xor(hash(t)) FROM (SELECT * EXCLUDE (src_loaded_at) FROM lake.{t}) t").fetchall()[0]
        except Exception as e:
            n, h = None, str(e)[:120]
        out[t] = [n, str(h)]
    c.close()
    return out


def drop_dbt_tables():
    from lakectl.__main__ import writer
    c = writer()
    for t in DBT_TABLES:
        c.execute(f"DROP TABLE IF EXISTS lake.{t}")
    c.close()


def job_dbt(a):
    """dbt run per day slice. The target tables are created first, empty, by a run over a day with no data (as a deploy
    would). Then the whole span is backfilled by 1 or N processes, each delete+insert on its own days. With --refill
    the first pass fills every day, so the timed pass replaces existing rows (a recompute after a reprocess)."""
    pipelines = os.path.join(REPO, "pipelines")
    days = sorted(day_files(a.data))
    drop_dbt_tables()
    seed_days = [dt.date(1900, 1, 1)] if not a.refill else days      # empty tables, or a full first pass to redo
    seed = subprocess.run(dbt_cmd(seed_days, a.threads, "/tmp/d3-dbt-seed"), cwd=pipelines, env=dbt_env(a.threads),
                          capture_output=True, text=True)
    if seed.returncode:
        sys.exit("dbt seed run failed:\n" + seed.stdout[-3000:] + seed.stderr[-2000:])
    s = Sampler()
    s.start()
    t = time.time()
    procs = []
    for i, sl in enumerate(slices(days, a.workers)):
        log = open(f"/tmp/d3-dbt-w{i}.log", "w")
        td = f"/tmp/d3-dbt-w{i}"
        subprocess.run(["rm", "-rf", td])
        cmd = dbt_cmd(sl, a.threads, td, a.strategy)
        script = dbt_retry_script(cmd, td, a.max_retries)
        if os.environ.get("D3_PIN"):
            lst = os.environ["D3_PIN"].split(",")
            script = ["taskset", "-c", lst[i % len(lst)], *script]
        p = subprocess.Popen(script, cwd=pipelines, env=dbt_env(a.threads),
                             stdout=log, stderr=subprocess.STDOUT)
        s.watch(f"w{i}", p.pid)
        procs.append((i, sl, p, time.time()))
    res = []
    for i, sl, p, ts in procs:
        p.wait()
        txt = open(f"/tmp/d3-dbt-w{i}.log").read()
        res.append(dict(worker=i, days=len(sl), first=str(sl[0]), last=str(sl[-1]), seconds=round(time.time() - ts, 2),
                        exit=p.returncode, retries=txt.count("D3_RETRY"), conflicts=txt.count("Transaction conflict"),
                        conflict_lines=sorted({ln.strip()[:200] for ln in txt.splitlines() if "Transaction conflict" in ln
                                               or "ERROR creating" in ln or "Database Error in" in ln}),
                        tail=txt[-600:] if p.returncode else ""))
    wall = time.time() - t
    s.stop()
    return dict(days=len(days), models=DBT_SELECT.split(), strategy=a.strategy or "delete+insert", refill=a.refill,
                wall_s=round(wall, 2), retries=sum(r["retries"] for r in res), conflicts=sum(r["conflicts"] for r in res),
                workers_out=res,
                ok=all(r["exit"] == 0 for r in res), digest=table_digest(), **s.summary())


# ------------------------------------------------------------------------------------------------ main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("job", choices=["close", "close-short", "reprocess", "scan", "q01", "dbt"])
    ap.add_argument("--data", required=True)
    ap.add_argument("--workers", type=int, default=1)
    ap.add_argument("--threads", type=int, default=None, help="DuckDB threads per worker (default: DuckDB's own)")
    ap.add_argument("--memory-limit", default=None)
    ap.add_argument("--days", type=int, default=None, help="close only the first N days")
    ap.add_argument("--max-retries", type=int, default=8)
    ap.add_argument("--per-packet", action="store_true", help="close-short: build each day packet by packet")
    ap.add_argument("--queries", default="Q05,Q09")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--clients", type=int, default=10)
    ap.add_argument("--seconds", type=int, default=30)
    ap.add_argument("--strategy", default=None, help="dbt: incremental strategy for the timed pass (append, ...)")
    ap.add_argument("--refill", action="store_true", help="dbt: time a second pass over days that already hold rows")
    ap.add_argument("--label", default="")
    ap.add_argument("--out", default=os.path.join(REPO, "testbed", "results", "d3"))
    a = ap.parse_args()
    import duckdb
    import psutil
    t = time.time()
    if a.job in ("close", "close-short", "reprocess"):
        r = job_close(a, reprocess=a.job == "reprocess", short=a.job == "close-short")
    elif a.job == "scan":
        r = job_scan(a)
    elif a.job == "q01":
        r = job_q01(a)
    else:
        r = job_dbt(a)
    with open(os.path.join(a.data, "manifest.json")) as f:
        man = json.load(f)
    rec = dict(job=a.job, label=a.label, dataset=os.path.basename(os.path.abspath(a.data)), dataset_rows=man["rows"],
               workers=a.workers if a.job != "q01" else a.clients, threads=a.threads, memory_limit=a.memory_limit,
               host=platform.node(), cpus=os.cpu_count(), ram_gb=round(psutil.virtual_memory().total / 2**30, 1),
               duckdb=duckdb.__version__, started=dt.datetime.fromtimestamp(t, dt.timezone.utc).isoformat(timespec="seconds"),
               pinned_cpus=os.environ.get("D3_PIN"), synthetic=True, **r)
    os.makedirs(a.out, exist_ok=True)
    name = f"{a.job}-{rec['dataset']}-w{rec['workers']}-t{a.threads or 'auto'}{('-' + a.label) if a.label else ''}.json"
    if os.path.exists(os.path.join(a.out, name)):
        name = name[:-5] + time.strftime("-%H%M%S") + ".json"
    with open(os.path.join(a.out, name), "w") as f:
        json.dump(rec, f, indent=1, default=str)
    brief = {k: v for k, v in rec.items() if k not in ("workers_out", "scans")}
    print(json.dumps(brief, default=str))
    if a.job == "scan":
        for qid, runs in r["scans"].items():
            print(qid, [(x.get("wall_s"), x.get("correct")) for x in runs])


if __name__ == "__main__":
    main()
