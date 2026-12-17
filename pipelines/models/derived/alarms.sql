{{ config(materialized='incremental', incremental_strategy=var('incremental_strategy', 'delete+insert'), unique_key='day', pre_hook="{{ stamp() }}") }}
-- Every alarm state change (0 none, 1 yellow, 2 red) of every channel that has limits or alarm states.
-- "All alarms in a year" is answered from this table in under a second instead of scanning every file (D11).
WITH alarmable AS (SELECT channel_id FROM {{ source('ref', 'channels') }}
                   WHERE coalesce(warn_lo, warn_hi, crit_lo, crit_hi) IS NOT NULL OR state_alarm IS NOT NULL),
src AS (SELECT * FROM {{ core_input() }} WHERE channel_id IN (SELECT channel_id FROM alarmable)),
t AS (SELECT channel_id, scet, coalesce(eu, dn::DOUBLE) AS value, dn, alarm, loaded_at,
             lag(alarm, 1, 0) OVER (PARTITION BY channel_id ORDER BY scet) AS prev
      FROM src)
SELECT date_trunc('day', t.scet) AS day, t.scet, t.channel_id, c.name, c.subsystem, t.prev AS alarm_from, t.alarm AS alarm_to,
       CASE t.alarm WHEN 2 THEN 'RED' WHEN 1 THEN 'YELLOW' ELSE 'CLEAR' END AS state,
       t.value, CASE WHEN c.type = 'STATUS' THEN c.labels[t.dn + 1] END AS label, c.units,
       (SELECT max(loaded_at) FROM src) AS src_loaded_at
FROM t JOIN {{ source('ref', 'channels') }} c USING (channel_id)
WHERE t.alarm != t.prev
  AND date_trunc('day', t.scet) IN (SELECT d FROM {{ core_days() }})
