{{ config(
    materialized='incremental', incremental_strategy=var('incremental_strategy', 'delete+insert'), unique_key='day', pre_hook="{{ stamp() }}",
    meta={'channel': 'PWR_BUS_P', 'units': 'W', 'owner': 'analyst1', 'inputs': ['PWR_BUS_V', 'PWR_BUS_I'],
          'description': 'Main bus power = PWR_BUS_V x PWR_BUS_I (current sample at most 2 s older than the voltage)'},
    tags=['derived_channel']
) }}
{% set v = ch('PWR_BUS_V') %}{% set i = ch('PWR_BUS_I') %}
-- A derived channel: recomputes only the days whose inputs ARRIVED since the last run (arrival watermark, D11).
WITH days AS (SELECT d AS day FROM {{ core_days(v ~ ', ' ~ i) }}),
v AS (SELECT scet, eu, loaded_at FROM {{ source('tlm', 'telemetry') }}
      WHERE channel_id = {{ v }} AND date_trunc('day', scet) IN (SELECT day FROM days)),
-- current samples of the day, plus the last 2 s of the day before (a voltage at 00:00:01 pairs with one of those)
i AS (SELECT scet, eu, loaded_at FROM {{ source('tlm', 'telemetry') }}
      WHERE channel_id = {{ i }} AND (date_trunc('day', scet) IN (SELECT day FROM days)
                                      OR date_trunc('day', scet + INTERVAL 2 SECOND) IN (SELECT day FROM days)))
SELECT date_trunc('day', v.scet) AS day, v.scet, round(v.eu * i.eu, 3) AS eu, greatest(v.loaded_at, i.loaded_at) AS src_loaded_at
FROM v ASOF JOIN i ON v.scet >= i.scet
WHERE v.scet - i.scet <= INTERVAL 2 SECOND
