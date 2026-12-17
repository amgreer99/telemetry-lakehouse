{{ config(materialized='incremental', incremental_strategy=var('incremental_strategy', 'delete+insert'), unique_key='day', pre_hook="{{ stamp() }}",
          tags=['detection'],
          meta={'recipe': 'rolling sigma envelope on residuals', 'channel': 'PWR_BUS_V', 'residual_min': 5, 'baseline_min': 360, 'n_sigma': 4}) }}
{% set v = ch('PWR_BUS_V') %}
-- One-minute means of PWR_BUS_V. A plain mean +/- N sigma envelope finds nothing on an orbit-periodic channel (the orbit
-- swing inflates sigma), so: residual = minute mean minus the mean of the previous 5 minutes; baseline = mean and stddev
-- of the residuals over the previous 360 minutes; flag |residual - mean| > 4 sigma.
WITH src AS {{ core_input(v) }},
mm AS (SELECT time_bucket(INTERVAL 1 MINUTE, scet) AS m, avg(eu) AS x FROM src GROUP BY 1),
r AS (SELECT m, x, x - avg(x) OVER (ORDER BY m RANGE BETWEEN INTERVAL 5 MINUTE PRECEDING AND INTERVAL 1 MINUTE PRECEDING) AS res FROM mm),
b AS (SELECT m, x, res, avg(res) OVER w AS mu, stddev_samp(res) OVER w AS sd, count(res) OVER w AS nb
      FROM r WINDOW w AS (ORDER BY m RANGE BETWEEN INTERVAL 360 MINUTE PRECEDING AND INTERVAL 1 MINUTE PRECEDING))
SELECT date_trunc('day', m) AS day, m AS minute, round(x, 4) AS x, round(mu, 5) AS mu, round(sd, 5) AS sd,
       round((res - mu) / sd, 2) AS z, (SELECT max(loaded_at) FROM src) AS src_loaded_at
FROM b WHERE nb >= 60 AND sd > 0 AND abs(res - mu) > 4 * sd
  AND date_trunc('day', m) IN (SELECT d FROM {{ core_days(v) }})
