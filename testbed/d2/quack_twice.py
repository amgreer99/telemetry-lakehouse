"""Demo D2: how many times does a Quack server execute one client query?   SYNTHETIC DATA ONLY (no data at all).

A Python UDF with a side effect counts its own calls on the server; the client sends one query through
`srv.query()` and one through `quack_query()`. DuckDB 2.0.0 with the quack extension printed 2 and 2.
"""
import duckdb

s = duckdb.connect()
s.execute("LOAD quack")
calls = [0]


def cnt(x):
    calls[0] += 1
    return x


s.create_function("cnt", cnt, ["BIGINT"], "BIGINT", side_effects=True)
s.execute("CALL quack_serve('quack:127.0.0.1:9595', token => 'probe-token')")
c = duckdb.connect()
c.execute("LOAD quack")
c.execute("ATTACH 'quack:127.0.0.1:9595' AS srv (TOKEN 'probe-token')")
print(c.sql("FROM srv.query('SELECT cnt(42) AS x')").fetchall(), "server executions via srv.query():", calls[0])
calls[0] = 0
print(c.sql("FROM quack_query('quack:127.0.0.1:9595', 'SELECT cnt(42) AS x', token => 'probe-token')").fetchall(),
      "server executions via quack_query():", calls[0])
