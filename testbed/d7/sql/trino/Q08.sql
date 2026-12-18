-- Q08 pass_summary, Trino dialect. Trino does not qualify USING columns.
WITH lock AS (
  SELECT p.pass_id, count(*) FILTER (WHERE t.dn = 1) AS n_lock
  FROM contact_plan p JOIN telemetry t ON t.scet >= p.aos AND t.scet < p.los
  WHERE t.channel_id = (SELECT channel_id FROM dictionary WHERE name = 'COMM_RX_LOCK')
  GROUP BY p.pass_id),
snr AS (
  SELECT p.pass_id, count(*) AS n_snr, avg(t.eu) AS mean_snr, max(t.eu) AS max_snr
  FROM contact_plan p JOIN telemetry t ON t.scet >= p.aos AND t.scet < p.los
  WHERE t.channel_id = (SELECT channel_id FROM dictionary WHERE name = 'COMM_SNR')
  GROUP BY p.pass_id)
SELECT pass_id, p.station, coalesce(l.n_lock, 0) AS n_lock, coalesce(s.n_snr, 0) AS n_snr, s.mean_snr, s.max_snr
FROM contact_plan p LEFT JOIN lock l USING (pass_id) LEFT JOIN snr s USING (pass_id)
ORDER BY pass_id
