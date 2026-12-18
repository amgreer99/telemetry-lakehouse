-- Q07 condition_intervals, DataFusion dialect
WITH s AS (
  SELECT t.scet, t.dn = array_position(d.labels, '{q07_state}') - 1 AS on_
  FROM telemetry t JOIN dictionary d USING (channel_id)
  WHERE d.name = '{q07_channel}'),
g AS (SELECT *, sum(CASE WHEN on_ THEN 0 ELSE 1 END) OVER (ORDER BY scet) AS grp FROM s)
SELECT min(scet) AS first_scet, max(scet) AS last_scet, count(*) AS n_samples
FROM g WHERE on_ GROUP BY grp ORDER BY first_scet
