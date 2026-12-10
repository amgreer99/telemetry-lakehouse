{{ config(materialized='table', pre_hook="{{ stamp() }}") }}
{% set v = ch('PWR_BUS_V') %}{% set soc = ch('BATT_SOC') %}{% set snr = ch('COMM_SNR') %}
-- One row per ground contact so far: peak bus voltage, lowest state of charge, mean SNR, alarm changes during the pass.
WITH p AS (SELECT * FROM {{ source('ref', 'passes') }} WHERE aos < now()::TIMESTAMP),
t AS (SELECT channel_id, scet, eu FROM {{ source('tlm', 'telemetry') }}
      WHERE channel_id IN ({{ v }}, {{ soc }}, {{ snr }}) AND scet >= (SELECT min(aos) FROM p))
SELECT p.pass_id, p.station, p.aos, p.los, p.duration_s,
       max(t.eu) FILTER (WHERE t.channel_id = {{ v }}) AS peak_bus_v,
       min(t.eu) FILTER (WHERE t.channel_id = {{ soc }}) AS min_soc,
       round(avg(t.eu) FILTER (WHERE t.channel_id = {{ snr }}), 2) AS mean_snr_db,
       (SELECT count(*) FROM {{ ref('alarms') }} a WHERE a.scet BETWEEN p.aos AND p.los AND a.alarm_to > 0) AS alarms_raised
FROM p LEFT JOIN t ON t.scet BETWEEN p.aos AND p.los
GROUP BY ALL ORDER BY p.aos
