# Row-by-row, in-order comparison of two dumps of closed-day files (synthetic): python compare.py <before-dir> <after-dir>.
# loaded_at always differs. In rollups, t_min/t_max are known not to be deterministic (D3 side finding) and eu_avg is a
# floating-point mean, so those three are reported separately; every other column must match exactly.
import sys, os, glob, duckdb
a, b = sys.argv[1], sys.argv[2]
c = duckdb.connect()
fa = sorted(os.path.relpath(f, a) for f in glob.glob(f"{a}/**/*.parquet", recursive=True))
fb = sorted(os.path.relpath(f, b) for f in glob.glob(f"{b}/**/*.parquet", recursive=True))
assert fa == fb, (set(fa) ^ set(fb))
bad = 0
for f in fa:
    roll = "/rollups/" in f
    ex = "loaded_at, t_min, t_max, eu_avg" if roll else "loaded_at"
    q = lambda d: f"SELECT * EXCLUDE ({ex}) FROM read_parquet('{d}/{f}', file_row_number = true, hive_partitioning = false)"
    na, nb = (c.execute(f"SELECT count(*) FROM '{d}/{f}'").fetchall()[0][0] for d in (a, b))
    diff = c.execute(f"SELECT count(*) FROM (({q(a)}) EXCEPT ALL ({q(b)}))").fetchall()[0][0]
    tdiff, ndiff, mx = c.execute(f"""SELECT count(*) FILTER (WHERE x.t_min <> y.t_min OR x.t_max <> y.t_max),
        count(*) FILTER (WHERE x.eu_avg IS DISTINCT FROM y.eu_avg), max(abs(x.eu_avg - y.eu_avg)) FROM
        read_parquet('{a}/{f}', file_row_number = true) x JOIN read_parquet('{b}/{f}', file_row_number = true) y USING (file_row_number)""").fetchall()[0] if roll else (0, 0, 0)
    if na != nb or diff:
        bad += 1; print("DIFF", f, na, nb, diff)
    elif roll:
        print(f"{f}: other columns identical; t_min/t_max differ in {tdiff} of {na} rows; eu_avg in {ndiff}, max abs {mx:.3g}")
print(len(fa), "files compared;", bad, "differ")
