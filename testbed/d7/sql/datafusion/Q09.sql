-- Q09 daily_channel_stats, DataFusion dialect (scet is naive UTC in the lake)
SELECT CAST(t.scet AS DATE) AS date, d.name, count(*) AS n, min(t.eu) AS min_eu, max(t.eu) AS max_eu,
       avg(t.eu) AS mean_eu
FROM telemetry t JOIN dictionary d USING (channel_id)
WHERE d.type = 'FLOAT'
GROUP BY 1, 2 ORDER BY date, d.name
