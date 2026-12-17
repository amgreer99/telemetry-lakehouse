{{ config(materialized='incremental', incremental_strategy=var('incremental_strategy', 'delete+insert'), unique_key='day', pre_hook="{{ stamp() }}",
          tags=['detection'],
          meta={'recipe': 'Mann-Kendall trend', 'channel': 'BATT_TEMP', 'window_min': 30, 'abs_s_min': 348}) }}
{% set t = ch('BATT_TEMP') %}
-- Mann-Kendall S over the last 30 one-minute means (435 pairs); a minute is "trending" when |S| >= 348 (80% of pairs agree).
-- Consecutive trending minutes with the same sign merge into one trend window.
WITH src AS {{ core_input(t) }},
mm AS (SELECT time_bucket(INTERVAL 1 MINUTE, scet) AS m, avg(eu) AS x FROM src GROUP BY 1),
w30 AS (SELECT m, list(x ORDER BY m) OVER (ORDER BY m RANGE BETWEEN INTERVAL 29 MINUTE PRECEDING AND CURRENT ROW) AS l FROM mm),
pairs AS (SELECT m, list_sum(list_transform(range(1, 31), lambda i: list_sum(list_transform(range(i + 1, 31), lambda j: sign(l[j] - l[i]))))) AS s
          FROM w30 WHERE len(l) = 30),
f AS (SELECT m, s, sign(s) AS dir FROM pairs WHERE abs(s) >= 348),
g AS (SELECT *, m - (row_number() OVER (PARTITION BY dir ORDER BY m)) * INTERVAL 1 MINUTE AS grp FROM f),
w AS (SELECT dir, min(m) - INTERVAL 29 MINUTE AS t_start, max(m) + INTERVAL 1 MINUTE AS t_end, max(abs(s)) AS s_max, count(*) AS n_min
      FROM g GROUP BY dir, grp)
SELECT date_trunc('day', t_start) AS day, t_start, t_end, CASE WHEN dir > 0 THEN 'rising' ELSE 'falling' END AS direction,
       s_max, n_min, (SELECT max(loaded_at) FROM src) AS src_loaded_at
FROM w WHERE date_trunc('day', t_start) IN (SELECT d FROM {{ core_days(t) }})
