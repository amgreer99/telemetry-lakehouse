-- Q01 raw_window, DataFusion dialect (same meaning as the testbed's Q01)
SELECT t.scet, t.dn, t.eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE d.name = '{q01_channel}'
  AND t.scet >= to_timestamp_millis({q01_t0_ms}) AND t.scet < to_timestamp_millis({q01_t1_ms})
ORDER BY t.scet
