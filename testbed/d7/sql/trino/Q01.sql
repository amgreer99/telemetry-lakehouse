-- Q01 raw_window, Trino dialect (same meaning as the testbed's Q01; the lake stores naive UTC)
SELECT t.scet, t.dn, t.eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE d.name = '{q01_channel}'
  AND t.scet >= date_add('millisecond', {q01_t0_ms}, TIMESTAMP '1970-01-01 00:00:00.000000') AND t.scet < date_add('millisecond', {q01_t1_ms}, TIMESTAMP '1970-01-01 00:00:00.000000')
ORDER BY t.scet
