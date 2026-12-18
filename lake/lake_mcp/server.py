"""lake-mcp: a small, read-only MCP server over lakekit (D15).

A thin tool set instead of a generic DuckDB MCP server, because a generic one can still read the local
filesystem: channel search, channel reads (raw or rollups, downsampled), passes, alarms, detections, the
derived-channel registry, and scoped read-only SQL. The DuckDB session has the shared catalog attached READ_ONLY,
local file access disabled and its configuration locked.

  python -m lake_mcp.server                 stdio (for a laptop: production shape, runs under your own key)
  python -m lake_mcp.server --http 8000     streamable HTTP at http://localhost:8000/mcp (the demo container)
"""
import datetime as dt
import os
import sys
import threading
from pathlib import Path

from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings

import lakekit

MAX_ROWS = 500
_lock = threading.Lock()
_con = lakekit.connect()
_con.execute("SET disabled_filesystems = 'LocalFileSystem'")
_con.execute("SET lock_configuration = true")

server = MCPServer(
    name="lake",
    instructions=("Read-only access to a spacecraft telemetry lakehouse (SYNTHETIC demo data). Times are UTC. "
                  "Find channels with search_channels, read them with read_channel, and use list_passes, list_alarms and "
                  "list_detections for events. query() runs one read-only SQL statement: telemetry via "
                  "telem(channel_id, t0, t1) / chan(['NAME'], t0, t1) / rollup('NAME', t0, t1, '60s'|'1h'), catalog tables "
                  "under lake.<schema>.<table> (tlm, ref, derived, detect, reports). To write notebook or derived-channel code "
                  "for the user, read the lakekit_rules prompt (also the resource lake://rules)."))

_RULES = (Path(lakekit.__file__).with_name("RULES.md")).read_text()


@server.resource("lake://rules", name="lakekit_rules", mime_type="text/markdown",
                 description="How to write lakekit / Narwhals / derived-channel code for this lake")
def rules_resource() -> str:
    return _RULES


@server.prompt(name="lakekit_rules", description="Rules for writing lakekit, Narwhals and derived-channel code")
def rules_prompt() -> str:
    return _RULES


def _rows(sql, params=None, limit=MAX_ROWS):
    with _lock:
        r = _con.execute(sql, params) if params else _con.execute(sql)
        cols = [d[0] for d in r.description]
        rows = r.fetchall()
    out = [{k: (v.isoformat() if isinstance(v, (dt.datetime, dt.date)) else v) for k, v in zip(cols, row)} for row in rows[:limit]]
    return {"rows": out, "truncated": len(rows) > limit, "row_count": len(rows)}


def _t(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None) if s else None


@server.tool()
def search_channels(text: str) -> dict:
    """Find telemetry channels by name, subsystem (PWR, THRM, ADCS, COMM, CDH, INST...) or words in the description."""
    return _rows("""SELECT name, channel_id, subsystem, type, units, description, warn_lo, warn_hi, crit_lo, crit_hi
                    FROM channels WHERE name ILIKE '%' || $1 || '%' OR description ILIKE '%' || $1 || '%' OR subsystem ILIKE $1
                    ORDER BY channel_id""", [text], limit=100)


@server.tool()
def read_channel(name: str, start: str, end: str, max_points: int = 1000) -> dict:
    """Values of one channel between two ISO-8601 UTC times, downsampled to at most max_points buckets (min/max/avg per
    bucket). Spans over 31 days are served from the 1 h rollups."""
    t0, t1 = _t(start), _t(end)
    n = max(1, min(int(max_points), 5000))
    width_s = max(1, int((t1 - t0).total_seconds() / n))
    if (t1 - t0) > dt.timedelta(days=31):
        sql = f"""SELECT time_bucket(INTERVAL {max(width_s, 3600)} SECOND, bucket) AS t, min(eu_min) AS min, max(eu_max) AS max,
                         sum(eu_avg * n) / sum(n) AS avg, max(alarm_max) AS alarm
                  FROM rollup($1, $2, $3, '1h') GROUP BY 1 ORDER BY 1"""
    else:
        sql = f"""SELECT time_bucket(INTERVAL {width_s} SECOND, scet) AS t, min(value) AS min, max(value) AS max, avg(value) AS avg,
                         max(alarm) AS alarm, any_value(label) AS label
                  FROM chan([$1], $2, $3) GROUP BY 1 ORDER BY 1"""
    return _rows(sql, [name, t0, t1], limit=n)


@server.tool()
def list_passes(start: str, end: str) -> dict:
    """Ground contacts (AOS/LOS) between two ISO-8601 UTC times."""
    return _rows("SELECT * FROM lake.ref.passes WHERE aos < $2 AND los > $1 ORDER BY aos", [_t(start), _t(end)])


@server.tool()
def list_alarms(start: str, end: str, channel: str = "") -> dict:
    """Alarm state transitions (0 none, 1 yellow, 2 red) between two ISO-8601 UTC times, from the derived alarms table."""
    return _rows("""SELECT * FROM lake.derived.alarms WHERE scet >= $1 AND scet < $2 AND ($3 = '' OR name = $3)
                    ORDER BY scet""", [_t(start), _t(end), channel])


@server.tool()
def list_detections(start: str, end: str) -> dict:
    """Detections from the dbt models: over-voltage windows, residual-sigma outlier minutes, battery temperature trends."""
    t0, t1 = _t(start), _t(end)
    return {
        "over_voltage": _rows("SELECT * EXCLUDE (src_loaded_at) FROM lake.detect.det_threshold WHERE t_start >= $1 AND t_start < $2 ORDER BY t_start", [t0, t1]),
        "outlier_minutes": _rows("SELECT * EXCLUDE (src_loaded_at) FROM lake.detect.det_outlier WHERE minute >= $1 AND minute < $2 ORDER BY minute", [t0, t1]),
        "battery_trends": _rows("SELECT * EXCLUDE (src_loaded_at) FROM lake.detect.det_trend_mk WHERE t_start >= $1 AND t_start < $2 ORDER BY t_start", [t0, t1]),
    }


@server.tool()
def list_derived_channels() -> dict:
    """Derived channels published by the pipelines (name, owner, inputs, the model that computes it)."""
    return _rows("SELECT * FROM lake.ref.derived_channels")


@server.tool()
def query(sql: str) -> dict:
    """Run ONE read-only SQL statement (SELECT / FROM / WITH / SUMMARIZE / DESCRIBE). At most 500 rows are returned."""
    s = sql.strip().rstrip(";")
    head = s.split(None, 1)[0].upper() if s else ""
    if head not in ("SELECT", "FROM", "WITH", "SUMMARIZE", "DESCRIBE", "SHOW", "PIVOT", "UNPIVOT") or ";" in s:
        raise ValueError("only one read-only statement (SELECT, FROM, WITH, SUMMARIZE, DESCRIBE, SHOW) is allowed")
    return _rows(s)


def main():
    if "--http" in sys.argv:
        port = int(sys.argv[sys.argv.index("--http") + 1])
        # 0.0.0.0 inside a container (Compose publishes it on 127.0.0.1 only); on a host, set LAKE_MCP_HOST=127.0.0.1
        server.run("streamable-http", host=os.environ.get("LAKE_MCP_HOST", "0.0.0.0"), port=port,
                   transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    else:
        server.run("stdio")


if __name__ == "__main__":
    main()
