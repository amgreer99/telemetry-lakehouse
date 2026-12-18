-- Q02 multi_channel_window, DataFusion dialect
SELECT d.name, t.scet, t.dn, t.eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE array_has(make_array{q02_channels_tuple}, d.name)
  AND t.scet >= to_timestamp_millis({q02_t0_ms}) AND t.scet < to_timestamp_millis({q02_t1_ms})
ORDER BY d.name, t.scet
