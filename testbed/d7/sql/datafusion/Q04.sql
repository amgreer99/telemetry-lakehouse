-- Q04 latest_asof, DataFusion dialect
SELECT t.channel_id, d.name, max(t.scet) AS scet, last_value(t.dn ORDER BY t.scet) AS dn, last_value(t.eu ORDER BY t.scet) AS eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE t.scet <= to_timestamp_millis({q04_asof_ms})
GROUP BY t.channel_id, d.name ORDER BY t.channel_id
