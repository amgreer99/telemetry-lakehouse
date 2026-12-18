-- Q03 downsample_m4, DataFusion dialect
SELECT date_bin(INTERVAL '{q03_bucket_s} seconds', t.scet, TIMESTAMP '1970-01-01T00:00:00') AS bucket,
       count(*) AS n, min(t.eu) AS min_eu, max(t.eu) AS max_eu, avg(t.eu) AS mean_eu,
       first_value(t.eu ORDER BY t.scet) AS first_eu, last_value(t.eu ORDER BY t.scet) AS last_eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE d.name = '{q03_channel}'
GROUP BY 1 ORDER BY bucket
