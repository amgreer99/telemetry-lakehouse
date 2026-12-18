"""The example lakehouse as a lakehouse-testbed adapter (demo D0, the baseline). SYNTHETIC DATA ONLY.

Contract v1 (lakehouse-testbed docs/adapters.md): load(data_dir, manifest), run(qid, params) -> pyarrow.Table, close().
Optional harness hooks: feeds, visible_until(), ingest_file(path, meta), stats().

    # from the host, with the stack up for D0 (docs/testbed.md):
    from testbed_adapter import TelemetryLakehouse
    ad = TelemetryLakehouse(read="catalog")      # or read="keys"
    ad.load("data/day-s0", manifest)

What each step goes through, so the numbers mean the designed path and nothing else:

- load: the testbed's files are the day's replay. Each UTC day goes through `lakectl`'s own close-day path
  (dedup against whatever realtime is in live/, one Parquet file per day x packet at its static key, 60 s and 1 h
  rollups, one catalog commit, live batches removed, static keys verified against the commit). The testbed
  dictionary and contact plan replace ref.channels (and the dictionary key) and ref.passes.
- run, read="catalog": the workload SQL over the DuckLake catalog (lake.tlm.telemetry, ref.channels, ref.passes),
  attached read-only as lake_reader, data read through the Apache front door. This is "SQL over the whole table".
- run, read="keys": no catalog for telemetry (D1). Q01 uses lakekit's telem(), Q02 chan(), the rest read the
  closed days' static keys, computed from the dictionary; the dictionary comes from its key. Only ref.passes
  (Q08) comes from the catalog, because the contact plan has no static key.

The workload SQL is used as written except `::TIMESTAMPTZ` -> plain TIMESTAMP: the lake stores naive UTC timestamps,
and comparing them with TIMESTAMPTZ constants would cast the column and stop filter pushdown. Same meaning.

The lake must hold no other telemetry (start it with ./lake.sh d0-up, which sets HISTORY_DAYS=0 and leaves out the
simulator and Dagster). Dagster's hourly close-due would close a live testbed day with the *simulator* as replay.
"""
import datetime as dt
import glob
import json
import os
import subprocess
import time

from lakecore import keys

DATASET_MARKER = "ops.testbed_loads"


def _pkg_sql(qid):
    from lakehouse_testbed.adapters.duckdb_parquet import render, sql_text
    return sql_text(qid), render


def dataset_id(manifest):
    """One id for a testbed dataset: sha256 over its telemetry files' content_sha256 values, in path order."""
    import hashlib
    parts = sorted((f["path"], f["content_sha256"]) for f in manifest["files"] if f["path"].startswith("telemetry/"))
    return hashlib.sha256("".join(c for _, c in parts).encode()).hexdigest()


def _ms(ts_ms):
    return dt.datetime.fromtimestamp(ts_ms / 1000, dt.timezone.utc).replace(tzinfo=None)


def replay_sql(files, t0=None, t1=None):
    """Testbed telemetry rows as replay (src 2) in the lake's telemetry schema, with the lake's alarm rule.
    Needs the temp table sim_dict (the dictionary) in the session, as lakectl's close-day has."""
    from lakecore import sim
    lst = "[" + ", ".join(f"'{f}'" for f in files) + "]"
    win = ""
    if t0 is not None:
        win = f"WHERE r.scet >= '{t0}'::TIMESTAMP AND r.scet < '{t1}'::TIMESTAMP"
    eu = "CASE WHEN type = 'FLOAT' THEN r.eu ELSE r.dn::DOUBLE END"     # dictionary columns are unqualified, as in lakectl
    return f"""
    SELECT r.channel_id::INTEGER AS channel_id, r.scet, r.ert, r.dn::BIGINT AS dn, r.eu,
           0::UTINYINT AS status, {sim.alarm_case('r.dn', eu)} AS alarm,
           2::UTINYINT AS src, d.dict_version::SMALLINT AS dict_version, now()::TIMESTAMP AS loaded_at, r.packet::SMALLINT AS packet
    FROM (SELECT channel_id, packet, scet::TIMESTAMP AS scet, ert::TIMESTAMP AS ert, dn, eu FROM read_parquet({lst})) r
    JOIN sim_dict d USING (channel_id) {win}"""


class TelemetryLakehouse:
    name = "telemetry-lakehouse"
    feeds = ("history", "files", "kafka-frames", "nats-frames", "iggy-frames")   # nats/iggy: lakectl with LAKE_BROKER (D9)

    def __init__(self, read="catalog", threads=None, memory_limit=None, reload=False):
        if read not in ("catalog", "keys"):
            raise ValueError("read must be 'catalog' or 'keys'")
        self.read, self.threads, self.memory_limit, self.reload = read, threads, memory_limit, reload
        self.name = f"telemetry-lakehouse-{read}"
        self._w = None
        self._r = None
        self.load_info = {}

    # ------------------------------------------------------------------------------------------- writer side
    def _writer(self):
        if self._w is None:
            from lakectl.__main__ import writer
            self._w = writer()
            self._w.execute(f"CREATE TABLE IF NOT EXISTS lake.{DATASET_MARKER} (content_sha256 VARCHAR, tier VARCHAR, "
                            "rows BIGINT, days INTEGER, seconds DOUBLE, loaded_at TIMESTAMP)")
        return self._w

    def _replace_reference(self, c, data_dir):
        """Testbed dictionary -> ref.channels and the dictionary key; contact plan -> ref.passes. One commit."""
        from lakecore import catalog
        d = os.path.abspath(data_dir)
        cols = "channel_id, name, subsystem, packet, type, raw, a, b, units, labels, state_alarm, warn_lo, warn_hi, " \
               "crit_lo, crit_hi, rate_hz, description, dict_version, valid_from::TIMESTAMP AS valid_from"
        c.execute(f"CREATE OR REPLACE TEMP TABLE tb_dict AS SELECT {cols} FROM read_parquet('{d}/dictionary.parquet')")
        c.execute("BEGIN")
        catalog.commit_message(c, "testbed", f"testbed dictionary and contact plan from {os.path.basename(d)}")
        c.execute("DELETE FROM lake.ref.channels")
        c.execute("INSERT INTO lake.ref.channels SELECT * FROM tb_dict")
        c.execute("DELETE FROM lake.ref.passes")
        c.execute(f"INSERT INTO lake.ref.passes SELECT pass_id, station, aos::TIMESTAMP, los::TIMESTAMP, duration_s "
                  f"FROM read_parquet('{d}/contact_plan.parquet')")
        c.execute("COMMIT")
        c.execute(f"COPY (SELECT * FROM tb_dict ORDER BY channel_id) TO '{keys.DICT_KEY}' (FORMAT parquet, COMPRESSION zstd)")

    def load(self, data_dir, manifest):
        from lakectl.__main__ import close_day, load_dict_from_lake
        c = self._writer()
        sha = dataset_id(manifest)
        done = c.execute(f"SELECT rows, seconds FROM lake.{DATASET_MARKER} WHERE content_sha256 = ?", [sha]).fetchall()
        if done and not self.reload:
            self.load_info = dict(skipped=True, rows=done[0][0], seconds=done[0][1])
            return
        files = sorted(glob.glob(os.path.join(os.path.abspath(data_dir), "telemetry", "date=*", "*.parquet")))
        days = sorted({dt.date.fromisoformat(f.split("date=")[1][:10]) for f in files})
        other = c.execute("SELECT count(*) FROM lake.tlm.telemetry WHERE scet::DATE NOT IN (SELECT unnest(?::DATE[]))",
                          [days]).fetchall()[0][0]
        if other:
            raise RuntimeError(f"the lake holds {other:,} telemetry rows outside this dataset's days; D0 needs a lake with "
                               "only the testbed's data (./lake.sh reset, then ./lake.sh d0-up)")
        t = time.time()
        self._replace_reference(c, data_dir)
        t_ref = time.time() - t
        load_dict_from_lake(c)
        per_day = []
        for day in days:
            fs = [f for f in files if f"date={day}" in f]
            td = time.time()
            close_day(c, day, force=True, replay_sql=replay_sql(fs))
            per_day.append(dict(day=str(day), seconds=round(time.time() - td, 3)))
        el = time.time() - t
        rows = c.execute("SELECT count(*) FROM lake.tlm.telemetry").fetchall()[0][0]
        c.execute(f"DELETE FROM lake.{DATASET_MARKER}")
        c.execute(f"INSERT INTO lake.{DATASET_MARKER} VALUES (?, ?, ?, ?, ?, now())",
                  [sha, manifest.get("tier"), rows, len(days), el])
        self.load_info = dict(skipped=False, rows=rows, days=len(days), seconds=round(el, 3),
                              reference_seconds=round(t_ref, 3), rows_per_s=round(rows / el), per_day=per_day)

    def setup(self, data_dir, manifest):
        """Before a stream scenario: the testbed dictionary and contact plan, and an empty telemetry table. Frames then
        arrive through Kafka -> lakectl ingest (the running container), which reloads the dictionary from the catalog
        when it meets the feeder's layouts."""
        c = self._writer()
        n = c.execute("SELECT count(*) FROM lake.tlm.telemetry").fetchall()[0][0]
        if n:
            raise RuntimeError(f"the lake already holds {n:,} telemetry rows; a stream scenario needs an empty lake "
                               "(./lake.sh reset, then ./lake.sh d0-up)")
        self._replace_reference(c, data_dir)

    def ingest_file(self, path, meta):
        """A batch file (replay) that overwrites [meta t0_ms, t1_ms): closes each day it touches through lakectl's
        close-day path, keeping lake rows outside the interval. Whole-day files are the designed case (D7)."""
        from lakecore import otel
        from lakectl.__main__ import close_day, load_dict_from_lake
        otel.setup("testbed-adapter")
        c = self._writer()
        load_dict_from_lake(c)
        t0, t1 = _ms(meta["t0_ms"]), _ms(meta["t1_ms"])
        with otel.span("replay file", **{"lake.replay.path": os.path.basename(path), "lake.replay.t0": str(t0),
                                         "lake.replay.t1": str(t1)}):
            self._close_days(c, path, t0, t1, close_day)

    @staticmethod
    def _close_days(c, path, t0, t1, close_day):
        day = t0.date()
        while day <= (t1 - dt.timedelta(microseconds=1)).date():
            d0 = dt.datetime.combine(day, dt.time())
            lo, hi = max(t0, d0), min(t1, d0 + dt.timedelta(days=1))
            whole = lo == d0 and hi == d0 + dt.timedelta(days=1)
            close_day(c, day, force=True, replay_sql=replay_sql([os.path.abspath(path)], lo, hi),
                      window=None if whole else (lo, hi))
            day += dt.timedelta(days=1)

    def ingest_fd4(self, path, registry):
        """A front door's FD4 batch file (ADR 0021): narrow rows named by the front door, mapped to channel_id
        through its registry (native name -> channel_id), then closed in like any replay file over the interval in
        its manifest. A stand-in for the landing endpoint the ADR asks for; rows whose name the registry does not
        map are counted and left out, never guessed."""
        import tempfile
        c = self._writer()
        with open(path + ".json") as f:
            man = json.load(f)
        reg = registry.map if hasattr(registry, "map") else registry
        c.execute("CREATE OR REPLACE TEMP TABLE fd4_reg (native VARCHAR, channel_id INTEGER)")
        c.executemany("INSERT INTO fd4_reg VALUES (?, ?)", list(reg.items()))
        unmapped = c.execute(f"""SELECT count(*) FROM read_parquet('{os.path.abspath(path)}') f
                                 ANTI JOIN fd4_reg r ON r.native = f.channel""").fetchall()[0][0]
        tmp = tempfile.NamedTemporaryFile(suffix=".parquet", delete=False).name
        c.execute(f"""COPY (SELECT r.channel_id, d.packet::SMALLINT AS packet, f.scet, f.ert, f.dn, f.eu
                          FROM read_parquet('{os.path.abspath(path)}') f
                          JOIN fd4_reg r ON r.native = f.channel
                          JOIN (SELECT DISTINCT channel_id, packet FROM lake.ref.channels) d USING (channel_id)
                          ORDER BY channel_id, scet) TO '{tmp}' (FORMAT parquet)""")
        try:
            self.ingest_file(tmp, man)
        finally:
            os.unlink(tmp)
        return dict(rows=man["rows"], unmapped_rows=int(unmapped))

    # ------------------------------------------------------------------------------------------- reader side
    def _reader(self):
        if self._r is None:
            import lakekit
            c = lakekit.connect(threads=self.threads)
            if self.memory_limit:
                c.execute(f"SET memory_limit = '{self.memory_limit}'")
            if self.read == "catalog":
                c.execute("CREATE OR REPLACE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu FROM lake.tlm.telemetry")
                c.execute("CREATE OR REPLACE VIEW dictionary AS SELECT * FROM lake.ref.channels WHERE dict_version = 1")
            else:
                pk = [r[0] for r in c.execute("SELECT DISTINCT packet FROM channels ORDER BY 1").fetchall()]
                closed = c.execute("SELECT getvariable('closed_days')").fetchall()[0][0] or []
                files = [keys.day_key(d, p) for d in closed for p in pk]
                if not files:
                    raise RuntimeError("no closed days at static keys; load the dataset first")
                c.execute(f"CREATE OR REPLACE VIEW telemetry AS SELECT channel_id, scet, ert, dn, eu FROM read_parquet({files!r})")
                c.execute("CREATE OR REPLACE VIEW dictionary AS SELECT * FROM channels")
            c.execute("CREATE OR REPLACE VIEW contact_plan AS SELECT * FROM lake.ref.passes")
            self._r = c
        return self._r

    def connect(self):
        """Open the reader session (lakekit.connect, the views) outside any query's timing."""
        self._reader()

    def _sql(self, qid, params):
        sql, render = _pkg_sql(qid)
        sql = sql.replace("::TIMESTAMPTZ", "")
        if self.read == "keys" and qid == "Q01":
            cid = self._reader().execute("SELECT channel_id FROM channels WHERE name = ?", [params["q01_channel"]]).fetchall()[0][0]
            sql = (f"SELECT scet, dn, eu FROM telem({cid}, "      # an analyst's telem() takes the id; the lookup is timed too
                   "epoch_ms({q01_t0_ms}), epoch_ms({q01_t1_ms})) ORDER BY scet")
        if self.read == "keys" and qid == "Q02":
            sql = ("SELECT name, scet, dn, eu FROM chan({q02_channels}, epoch_ms({q02_t0_ms}), epoch_ms({q02_t1_ms})) "
                   "ORDER BY name, scet")
        return render(sql, params)

    def run(self, qid, params):
        rel = self._reader().sql(self._sql(qid, params))
        return rel.to_arrow_table() if hasattr(rel, "to_arrow_table") else rel.arrow()

    def visible_until(self):
        """Newest scet (epoch ms) a query would return now: closed days, live batches and the catalog agree on it."""
        c = self._reader()
        r = c.execute("SELECT epoch_ms(max(scet)) FROM lake.tlm.telemetry").fetchall()[0][0]
        return int(r) if r is not None else None

    def stats(self):
        """Files, bytes and rows in the catalog by area, plus per-container memory when Docker is reachable."""
        c = self._writer()
        out = {}
        for area, like in (("telemetry_closed", "%/telemetry/%"), ("telemetry_live", "%/live/%"), ("rollups", "%/rollups/%")):
            f, b, r = c.execute(f"""SELECT count(*), coalesce(sum(file_size_bytes), 0), coalesce(sum(record_count), 0)
                FROM __ducklake_metadata_lake.ducklake_data_file WHERE end_snapshot IS NULL AND path LIKE '{like}'""").fetchall()[0]
            out[f"{area}_files"], out[f"{area}_bytes"], out[f"{area}_rows"] = int(f), int(b), int(r)
        out["snapshots"] = c.execute("SELECT count(*) FROM __ducklake_metadata_lake.ducklake_snapshot").fetchall()[0][0]
        try:
            p = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"], capture_output=True, text=True, timeout=30)
            mem = {}
            for line in p.stdout.splitlines():
                j = json.loads(line)
                if "telemetry-lakehouse" in j["Name"]:
                    mem[j["Name"].replace("telemetry-lakehouse-", "").rsplit("-", 1)[0]] = j["MemUsage"].split(" / ")[0]
            out["containers"] = len(mem)
            out["container_mem"] = mem
        except Exception as e:   # no Docker on this host: leave it out
            out["container_mem_error"] = str(e)[:200]
        return out

    def close(self):
        for c in (self._r, self._w):
            if c is not None:
                c.close()
        self._r = self._w = None
