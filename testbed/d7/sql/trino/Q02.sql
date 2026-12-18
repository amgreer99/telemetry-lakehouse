-- Q02 multi_channel_window, Trino dialect
SELECT d.name, t.scet, t.dn, t.eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE d.name IN {q02_channels_tuple}
  AND t.scet >= date_add('millisecond', {q02_t0_ms}, TIMESTAMP '1970-01-01 00:00:00.000000') AND t.scet < date_add('millisecond', {q02_t1_ms}, TIMESTAMP '1970-01-01 00:00:00.000000')
ORDER BY d.name, t.scet
