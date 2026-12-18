-- Q06 state_transitions, DataFusion dialect
WITH s AS (
  SELECT t.scet, t.dn, lag(t.dn) OVER (ORDER BY t.scet) AS prev, d.labels
  FROM telemetry t JOIN dictionary d USING (channel_id)
  WHERE d.name = '{q06_channel}')
SELECT scet, labels[prev + 1] AS from_state, labels[dn + 1] AS to_state
FROM s WHERE prev IS NOT NULL AND dn <> prev ORDER BY scet
