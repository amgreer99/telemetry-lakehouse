-- Q04 latest_asof, Trino dialect. Trino does not qualify USING columns.
SELECT channel_id, d.name, max(t.scet) AS scet, max_by(t.dn, t.scet) AS dn, max_by(t.eu, t.scet) AS eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE t.scet <= date_add('millisecond', {q04_asof_ms}, TIMESTAMP '1970-01-01 00:00:00.000000')
GROUP BY channel_id, d.name ORDER BY channel_id
