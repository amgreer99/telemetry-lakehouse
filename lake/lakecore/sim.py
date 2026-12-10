"""Synthetic spacecraft: the telemetry dictionary and a deterministic value generator.

SYNTHETIC DATA. Channels grouped in packets that share one sample clock, 1 Hz and 0.5 Hz
packets, typed raw widths with a calibration (eu = a*dn + b) for FLOAT channels, enum STATUS channels with long
dwell, constants, random-walk-like and noise channels, counters, and about 0.5 % of rows in alarm. It is scaled
down (163 channels, ~127 points/s, about 1/20 of the mission rate) so a laptop can hold a week of it, and it adds
named channels with orbit-driven physics so the demo plots and detections mean something.

Every value is a pure function of (channel, time): the history loader, the realtime C2 simulator and the
"replay" that closes a day all produce identical rows for the same instant. That is what lets the demo show
replay overwriting realtime without disagreeing with it.
"""
import datetime as dt

DICT_VERSION = 1
ORBIT_S = 5700.0          # 95 min orbit
# ---------------------------------------------------------------------------------------------------------------
# SQL helper macros. t = epoch seconds (DOUBLE), ms = epoch milliseconds (BIGINT), c = channel id.
MACROS = [
    "CREATE OR REPLACE MACRO sim_u(c, ms, k) AS (hash(c, ms, k) % 1000003)::DOUBLE / 1000003.0",
    "CREATE OR REPLACE MACRO sim_g(c, ms) AS (sim_u(c, ms, 1) + sim_u(c, ms, 2) + sim_u(c, ms, 3) + sim_u(c, ms, 4) - 2.0) * 1.732",
    f"CREATE OR REPLACE MACRO sim_ph(t) AS (t % {ORBIT_S}) / {ORBIT_S}",
    "CREATE OR REPLACE MACRO sim_sun(t) AS sim_ph(t) < 0.63",
    f"CREATE OR REPLACE MACRO sim_orb(t) AS floor(t / {ORBIT_S})::BIGINT",
    # over-voltage events: one orbit in four, starting at phase 0.20, lasting 60-210 s
    f"""CREATE OR REPLACE MACRO sim_ovv(t) AS hash(sim_orb(t), 'ov') % 4 = 0 AND sim_ph(t) >= 0.20
         AND sim_ph(t) < 0.20 + (60 + hash(sim_orb(t), 'd') % 150)::DOUBLE / {ORBIT_S}""",
    # one-minute voltage dips, about one a day: what the residual-sigma detection should find
    "CREATE OR REPLACE MACRO sim_dip(t) AS hash(floor(t / 60)::BIGINT, 'dip') % 1400 = 0",
    # instrument schedule: ON 2 h out of every 6 h, WARMUP for 10 min before
    """CREATE OR REPLACE MACRO sim_inst(t) AS CASE
         WHEN (t % 21600) >= 7200 AND (t % 21600) < 14400 THEN 3
         WHEN (t % 21600) >= 6600 AND (t % 21600) < 7200 THEN 2 ELSE 1 END""",
    # ground contacts: five a day, 8-15 min each, start jittered by up to an hour
    """CREATE OR REPLACE MACRO sim_pass_k(t) AS floor(((t % 86400) - 4680) / 17280)::BIGINT""",
    """CREATE OR REPLACE MACRO sim_aos(t) AS 4680 + sim_pass_k(t) * 17280 + hash(floor(t / 86400)::BIGINT, sim_pass_k(t), 'aos') % 3600""",
    """CREATE OR REPLACE MACRO sim_inpass(t) AS sim_pass_k(t) BETWEEN 0 AND 4
         AND (t % 86400) >= sim_aos(t)
         AND (t % 86400) < sim_aos(t) + 480 + hash(floor(t / 86400)::BIGINT, sim_pass_k(t), 'dur') % 420""",
    # battery warming episodes: in one 6 h block in three, +2.5 degC ramped in over hour 2-3 (Mann-Kendall target)
    """CREATE OR REPLACE MACRO sim_warm(t) AS CASE WHEN hash(floor(t / 21600)::BIGINT, 'warm') % 3 = 0
         THEN 2.5 * least(greatest(((t % 21600) - 7200) / 3600.0, 0), 1) ELSE 0 END""",
    # charging in sunlight (27.6 -> 28.8 V), discharging in eclipse (28.8 -> 27.6 V), continuous at both terminators
    "CREATE OR REPLACE MACRO sim_busv(t, c, ms) AS CASE WHEN sim_sun(t) THEN 27.6 + 1.2 * (1 - exp(-(sim_ph(t) * 5700) / 600)) "
    "ELSE 28.8 - 1.2 * (sim_ph(t) - 0.63) / 0.37 END + CASE WHEN sim_ovv(t) THEN 0.75 ELSE 0 END "
    "- CASE WHEN sim_dip(t) THEN 0.35 ELSE 0 END + 0.02 * sim_g(c, ms)",
]

# ---------------------------------------------------------------------------------------------------------------
# The dictionary. (cid, name, packet, type, raw, a, b, units, expr, limits (wl, wh, cl, ch) or None,
#                 labels or None, state alarm levels or None, description)
PACKETS = {  # packet -> (subsystem, rate_hz)
    1: ("PWR", 1.0), 2: ("THRM", 0.5), 3: ("ADCS", 1.0), 4: ("COMM", 1.0), 5: ("CDH", 1.0), 6: ("INST", 1.0),
    7: ("BULK", 1.0), 8: ("BULK", 1.0), 9: ("BULK", 0.5), 10: ("BULK", 0.5)}

_NAMED = [
    # --- PWR, packet 1 -------------------------------------------------------------------------------------
    (1, "PWR_BUS_V", 1, "FLOAT", "u2", 0.001, 0.0, "V", "sim_busv(t, c, ms)", (27.2, 29.2, 26.9, 29.6), None, None,
     "Main bus voltage. Orbit-periodic; over-voltage events in one orbit in four; rare one-minute dips"),
    (2, "PWR_BUS_I", 1, "FLOAT", "u2", 0.001, 0.0, "A",
     "3.1 + CASE WHEN sim_inst(t) = 3 THEN 1.4 WHEN sim_inst(t) = 2 THEN 0.6 ELSE 0 END "
     "+ CASE WHEN sin(2 * pi() * sim_ph(t) - 1.2) < -0.6 THEN 0.5 ELSE 0 END + 0.03 * sim_g(c, ms)",
     (None, 5.2, None, 5.6), None, None, "Main bus current"),
    (3, "PWR_SA_I", 1, "FLOAT", "u2", 0.001, 0.0, "A",
     "CASE WHEN sim_sun(t) THEN 7.2 + 0.5 * sin(pi() * sim_ph(t) / 0.63) + 0.05 * sim_g(c, ms) ELSE 0.01 * abs(sim_g(c, ms)) END",
     None, None, None, "Solar array current; zero in eclipse"),
    (4, "BATT_TEMP", 1, "FLOAT", "u2", 0.01, -100.0, "degC",
     "18 + 0.3 * sin(2 * pi() * t / 86400) + sim_warm(t) + 0.05 * sim_g(c, ms)",
     (16.5, 19.7, 15.0, 21.5), None, None, "Battery temperature (heater-controlled); warming episodes in one 6 h block in three"),
    (5, "BATT_V", 1, "FLOAT", "u2", 0.001, 0.0, "V", "sim_busv(t, c, ms - 1) - 0.3", (26.9, 28.9, 26.6, 29.3), None, None,
     "Battery voltage"),
    (6, "BATT_SOC", 1, "FLOAT", "u2", 0.01, 0.0, "%",
     "CASE WHEN sim_sun(t) THEN 100 - 18 * exp(-(sim_ph(t) * 5700) / 900) ELSE 100 - 18 * (sim_ph(t) - 0.63) / 0.37 END "
     "+ 0.05 * sim_g(c, ms)", (75.0, None, 60.0, None), None, None, "Battery state of charge"),
    (7, "PWR_HTR_STATE", 1, "STATUS", "u1", 1, 0, "",
     "CASE WHEN sin(2 * pi() * sim_ph(t) - 1.2) < -0.6 THEN 1 ELSE 0 END", None, ["OFF", "ON"], None, "Battery heater"),
    (8, "PWR_MODE", 1, "STATUS", "u1", 1, 0, "", "CASE WHEN sim_ovv(t) THEN 1 ELSE 0 END", None,
     ["NOMINAL", "DEGRADED", "FAULT"], [0, 1, 2], "Power subsystem mode"),
    # --- THRM, packet 2 (0.5 Hz) -----------------------------------------------------------------------------
    *[(10 + i, n, 2, "FLOAT", "u2", 0.01, -100.0, "degC",
       f"{base} + {amp} * sin(2 * pi() * sim_ph(t) + {ph}) + 0.05 * sim_g(c, ms)",
       (base - amp - 6, base + amp + 4, base - amp - 10, base + amp + 8), None, None, f"{n.split('_', 1)[1]} temperature")
      for i, (n, base, amp, ph) in enumerate([
          ("THRM_PANEL_PX", 21, 9, 0.0), ("THRM_PANEL_MX", 15, 7, 3.1), ("THRM_PANEL_PY", 19, 8, 1.6),
          ("THRM_PANEL_MY", 17, 8, 4.7), ("THRM_PANEL_PZ", 24, 11, 0.8), ("THRM_PANEL_MZ", 9, 5, 3.9),
          ("THRM_RADIATOR", -12, 6, 2.0), ("THRM_PROP_TANK", 22, 1.5, 1.0), ("THRM_IMU", 26, 1.2, 0.5),
          ("THRM_OBC", 31, 2.5, 0.3)])],
    (20, "THRM_HTR1_STATE", 2, "STATUS", "u1", 1, 0, "", "CASE WHEN sin(2 * pi() * sim_ph(t) + 3.1) < -0.7 THEN 1 ELSE 0 END",
     None, ["OFF", "ON"], None, "Panel heater 1"),
    # --- ADCS, packet 3 --------------------------------------------------------------------------------------
    *[(30 + i, f"RW{i + 1}_SPEED", 3, "SIGNED_INT", "i4", 1, 0, "rpm",
       f"round(1800 * sin(2 * pi() * t / 10800 + {i * 1.3}) + 400 * sin(2 * pi() * sim_ph(t) + {i}) + 3 * sim_g(c, ms))",
       (-5000, 5000, -6000, 6000), None, None, f"Reaction wheel {i + 1} speed") for i in range(4)],
    *[(34 + i, f"GYRO_{ax}", 3, "FLOAT", "i4", 1e-5, 0.0, "deg/s",
       f"{0.063 if ax == 'Y' else 0.0} + 0.002 * sim_g(c, ms)", None, None, None, f"Body rate, {ax} axis")
      for i, ax in enumerate("XYZ")],
    (37, "ADCS_MODE", 3, "STATUS", "u1", 1, 0, "", "1", None, ["IDLE", "ACTIVE", "SAFE"], [0, 0, 2], "Attitude control mode"),
    (38, "ATT_ERR", 3, "FLOAT", "u2", 1e-4, 0.0, "deg", "0.004 + 0.006 * abs(sim_g(c, ms)) + CASE WHEN sim_inst(t) = 2 THEN 0.02 ELSE 0 END",
     (None, 0.05, None, 0.1), None, None, "Attitude error"),
    (39, "SUN_ANGLE", 3, "FLOAT", "u2", 0.01, 0.0, "deg",
     "CASE WHEN sim_sun(t) THEN 25 + 10 * sin(2 * pi() * sim_ph(t) / 0.63) + 0.2 * sim_g(c, ms) ELSE 0 END",
     None, None, None, "Sun sensor angle; 0 in eclipse"),
    # --- COMM, packet 4 --------------------------------------------------------------------------------------
    (40, "COMM_RX_LOCK", 4, "STATUS", "u1", 1, 0, "", "CASE WHEN sim_inpass(t) THEN 1 ELSE 0 END", None, ["NOLOCK", "LOCK"], None,
     "Receiver lock: LOCK during ground contacts"),
    (41, "COMM_SNR", 4, "FLOAT", "u2", 0.01, 0.0, "dB",
     "CASE WHEN sim_inpass(t) THEN 9 + 4 * sin(pi() * ((t % 86400) - sim_aos(t)) / 700) + 0.3 * sim_g(c, ms) ELSE 0 END",
     None, None, None, "Uplink signal-to-noise ratio"),
    (42, "COMM_TX_ON", 4, "STATUS", "u1", 1, 0, "", "CASE WHEN sim_inpass(t) THEN 1 ELSE 0 END", None, ["OFF", "ON"], None,
     "Transmitter on"),
    (43, "COMM_FRAME_CNT", 4, "UNSIGNED_INT", "u2", 1, 0, "", "floor(t)::BIGINT % 65536", None, None, None, "Downlink frame counter"),
    # --- CDH, packet 5 ---------------------------------------------------------------------------------------
    (50, "CDH_CPU_LOAD", 5, "FLOAT", "u2", 0.01, 0.0, "%",
     "35 + 8 * sin(2 * pi() * t / 3600) + CASE WHEN sim_inst(t) = 3 THEN 12 ELSE 0 END + 2 * sim_g(c, ms)",
     (None, 80.0, None, 95.0), None, None, "Flight computer CPU load"),
    (51, "CDH_MEM_FREE", 5, "UNSIGNED_INT", "u4", 1, 0, "KB", "200000 + (floor(t / 600)::BIGINT * 37) % 20000",
     (50000, None, 20000, None), None, None, "Free memory"),
    (52, "CDH_SEQ_CNT", 5, "UNSIGNED_INT", "u1", 1, 0, "", "floor(t)::BIGINT % 256", None, None, None, "Packet sequence counter (wraps at 256)"),
    (53, "CDH_ERR_CNT", 5, "UNSIGNED_INT", "u2", 1, 0, "", "floor(t / 20000)::BIGINT % 65536", None, None, None, "Corrected memory errors"),
    (54, "FSW_VERSION", 5, "UNSIGNED_INT", "u2", 1, 0, "", "412", None, None, None, "Flight software build"),
    (55, "FSW_MODE", 5, "STATUS", "u1", 1, 0, "", "CASE WHEN sim_inst(t) = 3 THEN 2 ELSE 1 END", None,
     ["BOOT", "CRUISE", "SCIENCE", "SAFE"], [0, 0, 0, 2], "Flight software mode"),
    # --- INST, packet 6 --------------------------------------------------------------------------------------
    (60, "INST_STATE", 6, "STATUS", "u1", 1, 0, "", "sim_inst(t)", None, ["OFF", "STANDBY", "WARMUP", "ON"], None, "Instrument state"),
    (61, "INST_DET_T", 6, "FLOAT", "u2", 0.01, -100.0, "degC",
     "CASE WHEN sim_inst(t) = 3 THEN -20 + 0.1 * sim_g(c, ms) ELSE -5 + 0.1 * sim_g(c, ms) END", (None, 0.0, None, 5.0), None, None,
     "Detector temperature"),
    (62, "INST_HV_V", 6, "FLOAT", "u2", 0.1, 0.0, "V", "CASE WHEN sim_inst(t) = 3 THEN 1200 + 2 * sim_g(c, ms) ELSE 0 END",
     (None, 1250.0, None, 1300.0), None, None, "Detector high voltage"),
    (63, "INST_RATE", 6, "UNSIGNED_INT", "u2", 1, 0, "cps",
     "CASE WHEN sim_inst(t) = 3 THEN round(500 + 25 * sim_g(c, ms)) ELSE 0 END", None, None, None, "Detector count rate"),
]

# Bulk packets: the round-2 model families, unnamed (SUBSYS-NNNN, as the project's generator names them)
_SUBSYS = ["PWR", "THRM", "ADCS", "COMM", "PROP", "CDH", "INST", "GNC", "FSW", "MECH"]
_ENUMS = [["LOCK", "NOLOCK"], ["ON", "OFF"], ["ENABLED", "DISABLED"], ["OPEN", "CLOSED"],
          ["IDLE", "ACTIVE", "SAFE"], ["NOMINAL", "DEGRADED", "FAULT"]]


def _bulk():
    out = []
    cid = 100
    for p in (7, 8, 9, 10):
        for j in range(30):
            cid += 1
            name = f"{_SUBSYS[cid % 10]}-{cid:04d}"
            fam = ["const", "const", "const", "walk", "walk", "noise", "counter", "wrap8", "enum", "enum"][(cid * 7 + j) % 10]
            if fam == "const":
                out.append((cid, name, p, "UNSIGNED_INT", "u2", 1, 0, "", f"{(cid * 131) % 4000}", None, None, None, "constant"))
            elif fam == "walk":
                out.append((cid, name, p, "FLOAT", "u2", 0.01, -200.0, "",
                            f"round(40 * sin(2 * pi() * t / {7200 + cid * 97}) + 15 * sin(2 * pi() * t / {1300 + cid * 13}) + 0.05 * sim_g(c, ms), 1)",
                            (-53.0, 53.0, -56.0, 56.0) if cid % 3 == 0 else None, None, None, "slow walk"))
            elif fam == "noise":
                out.append((cid, name, p, "FLOAT", "u2", 0.001, 0.0, "", f"{10 + cid % 20} + 0.8 * sim_g(c, ms)", None, None, None, "noise"))
            elif fam == "counter":
                out.append((cid, name, p, "UNSIGNED_INT", "u4", 1, 0, "", f"floor(t / {30 + cid % 200})::BIGINT", None, None, None, "slow counter"))
            elif fam == "wrap8":
                out.append((cid, name, p, "UNSIGNED_INT", "u1", 1, 0, "", f"(floor(t)::BIGINT + {cid}) % 256", None, None, None, "8-bit wrap"))
            else:
                labels = _ENUMS[cid % len(_ENUMS)]
                al = [0, 0, 2] if labels[-1] in ("SAFE", "FAULT") else None
                out.append((cid, name, p, "STATUS", "u1", 1, 0, "",
                            f"hash({cid}, floor(t / {900 + cid * 11})::BIGINT) % {len(labels) if al is None else len(labels) * 40} % {len(labels)}"
                            if al is None else
                            f"CASE WHEN hash({cid}, floor(t / {900 + cid * 11})::BIGINT) % 60 = 0 THEN 2 ELSE hash({cid}, floor(t / {900 + cid * 11})::BIGINT) % 2 END",
                            None, labels, al, "enum with long dwell"))
    return out


CHANNELS = _NAMED + _bulk()


def dictionary_rows(valid_from):
    rows = []
    for (cid, name, p, typ, raw, a, b, units, expr, lim, labels, sal, desc) in CHANNELS:
        wl, wh, cl, ch = lim if lim else (None, None, None, None)
        rows.append(dict(channel_id=cid, name=name, subsystem=PACKETS[p][0] if PACKETS[p][0] != "BULK" else name.split("-")[0],
                         packet=p, type=typ, raw=raw, a=float(a), b=float(b), units=units, labels=labels,
                         state_alarm=sal, warn_lo=wl, warn_hi=wh, crit_lo=cl, crit_hi=ch, rate_hz=PACKETS[p][1],
                         description=desc, dict_version=DICT_VERSION, valid_from=valid_from))
    return rows


DICT_DDL = """channel_id INTEGER, name VARCHAR, subsystem VARCHAR, packet SMALLINT, type VARCHAR, raw VARCHAR,
  a DOUBLE, b DOUBLE, units VARCHAR, labels VARCHAR[], state_alarm UTINYINT[], warn_lo DOUBLE, warn_hi DOUBLE,
  crit_lo DOUBLE, crit_hi DOUBLE, rate_hz DOUBLE, description VARCHAR, dict_version SMALLINT, valid_from TIMESTAMP"""


def install(con):
    for m in MACROS:
        con.execute(m)
    return con


def load_dictionary(con, name="sim_dict"):
    """Create a temp table with the dictionary in a DuckDB connection."""
    import pyarrow as pa
    rows = dictionary_rows(dt.datetime(2026, 1, 1))
    con.execute(f"CREATE OR REPLACE TEMP TABLE {name} ({DICT_DDL})")
    tbl = pa.Table.from_pylist(rows)
    con.register("_dict_rows", tbl)
    con.execute(f"INSERT INTO {name} SELECT * FROM _dict_rows")
    con.unregister("_dict_rows")
    return name


def period_ms(p):
    return int(1000 / PACKETS[p][1])


def phase_ms(p):
    return (p * 137) % period_ms(p)      # packets are not all in phase


def raw_sql(t0_ms, t1_ms, packets=None):
    """SQL returning (channel_id, packet, ms, v) for every sample in [t0_ms, t1_ms). v is the engineering value
    (or enum code) before quantisation to the raw width."""
    parts = []
    for p in sorted(packets or PACKETS):
        per, ph = period_ms(p), phase_ms(p)
        first = ((t0_ms - ph + per - 1) // per) * per + ph
        n = max(0, (t1_ms - first + per - 1) // per)
        if n == 0:
            continue
        samples = f"(SELECT {first}::BIGINT + i * {per} AS ms, ({first}::BIGINT + i * {per}) / 1000.0 AS t FROM range({n}) r(i))"
        for (cid, name, pk, typ, raw, a, b, units, expr, *_rest) in CHANNELS:
            if pk != p:
                continue
            e = expr.replace("c, ms", f"{cid}, ms").replace("(c,", f"({cid},")
            parts.append(f"SELECT {cid}::INTEGER AS channel_id, {p}::SMALLINT AS packet, ms, ({e})::DOUBLE AS v FROM {samples} s")
    if not parts:
        return "SELECT NULL::INTEGER AS channel_id, NULL::SMALLINT AS packet, NULL::BIGINT AS ms, NULL::DOUBLE AS v WHERE false"
    return "\nUNION ALL\n".join(parts)


RANGE = {"u1": (0, 255), "u2": (0, 65535), "u4": (0, 4294967295), "i4": (-2147483648, 2147483647)}


def rows_sql(t0_ms, t1_ms, dict_table="sim_dict", src=2, loaded_at="now()", packets=None):
    """Narrow telemetry rows exactly as the lake stores them (D2 schema), with alarms from the dictionary."""
    return f"""
    WITH r AS ({raw_sql(t0_ms, t1_ms, packets)}),
    q AS (SELECT r.channel_id, r.packet, r.ms, d.type, d.a, d.b,
                 CASE WHEN d.type = 'FLOAT' THEN round((r.v - d.b) / d.a) ELSE round(r.v) END::BIGINT AS dn0, d.raw,
                 d.warn_lo, d.warn_hi, d.crit_lo, d.crit_hi, d.state_alarm
          FROM r JOIN {dict_table} d USING (channel_id)),
    v AS (SELECT *, CASE raw WHEN 'u1' THEN least(greatest(dn0, 0), 255) WHEN 'u2' THEN least(greatest(dn0, 0), 65535)
                     WHEN 'u4' THEN least(greatest(dn0, 0), 4294967295) ELSE dn0 END AS dn FROM q)
    SELECT channel_id, make_timestamp_ms(ms) AS scet, make_timestamp_ms(ms + 420) AS ert, dn,
           CASE WHEN type = 'FLOAT' THEN round(dn * a + b, 6) WHEN type = 'STATUS' THEN NULL ELSE dn::DOUBLE END AS eu,
           0::UTINYINT AS status,
           {alarm_case('dn', 'CASE WHEN type = \'FLOAT\' THEN dn * a + b ELSE dn::DOUBLE END')} AS alarm,
           {src}::UTINYINT AS src, {DICT_VERSION}::SMALLINT AS dict_version, {loaded_at}::TIMESTAMP AS loaded_at, packet
    FROM v"""


def alarm_case(dn, eu):
    return f"""(CASE WHEN type = 'STATUS' THEN coalesce(state_alarm[{dn} + 1], 0)
             WHEN {eu} >= crit_hi OR {eu} <= crit_lo THEN 2
             WHEN {eu} >= warn_hi OR {eu} <= warn_lo THEN 1 ELSE 0 END)::UTINYINT"""


def passes_sql(day0, ndays):
    """The contact plan: the same formula COMM_RX_LOCK uses, so ref.passes agrees with the telemetry."""
    return f"""
    WITH d AS (SELECT epoch(TIMESTAMP '{day0}')::BIGINT + i * 86400 AS d0 FROM range({ndays}) r(i)),
    k AS (SELECT d0, k, d0 + 4680 + k * 17280 + hash(floor(d0 / 86400)::BIGINT, k, 'aos') % 3600 AS aos,
                 480 + hash(floor(d0 / 86400)::BIGINT, k, 'dur') % 420 AS dur FROM d, range(5) r(k))
    SELECT printf('P%s-%d', strftime(to_timestamp(d0)::TIMESTAMP, '%Y%j'), k + 1) AS pass_id,
           ['WALLOPS', 'SVALBARD', 'MCMURDO', 'HAWAII', 'SANTIAGO'][k + 1] AS station,
           to_timestamp(aos)::TIMESTAMP AS aos, to_timestamp(aos + dur)::TIMESTAMP AS los, dur::INTEGER AS duration_s
    FROM k ORDER BY aos"""
