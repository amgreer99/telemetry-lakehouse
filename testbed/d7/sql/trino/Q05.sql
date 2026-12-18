-- Q05 alarm_counts, Trino dialect (element_at: NULL past the end, as DuckDB's list index)
WITH a AS (
  SELECT d.name,
         CASE WHEN d.type = 'STATUS' THEN coalesce(element_at(d.state_alarm, t.dn + 1), 0)
              WHEN t.eu >= d.crit_hi OR t.eu <= d.crit_lo THEN 2
              WHEN t.eu >= d.warn_hi OR t.eu <= d.warn_lo THEN 1 ELSE 0 END AS alarm
  FROM telemetry t JOIN dictionary d USING (channel_id))
SELECT name, count(*) FILTER (WHERE alarm = 1) AS n_warn, count(*) FILTER (WHERE alarm = 2) AS n_crit
FROM a GROUP BY name HAVING count(*) FILTER (WHERE alarm > 0) > 0 ORDER BY name
