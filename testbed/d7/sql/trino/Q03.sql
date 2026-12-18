-- Q03 downsample_m4, Trino dialect
SELECT date_add('second', date_diff('second', TIMESTAMP '1970-01-01 00:00:00.000000', t.scet) / {q03_bucket_s} * {q03_bucket_s}, TIMESTAMP '1970-01-01 00:00:00.000000') AS bucket,
       count(*) AS n, min(t.eu) AS min_eu, max(t.eu) AS max_eu, avg(t.eu) AS mean_eu,
       min_by(t.eu, t.scet) AS first_eu, max_by(t.eu, t.scet) AS last_eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE d.name = '{q03_channel}'
GROUP BY 1 ORDER BY bucket
