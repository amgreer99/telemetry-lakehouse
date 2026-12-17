{{ config(materialized='incremental', incremental_strategy=var('incremental_strategy', 'delete+insert'), unique_key='day', pre_hook="{{ stamp() }}",
          tags=['detection'],
          meta={'recipe': 'duration-qualified threshold', 'channel': 'PWR_BUS_V', 'threshold': 29.2, 'gap_s': 3, 'debounce_s': 5, 'min_s': 30}) }}
{% set v = ch('PWR_BUS_V') %}
-- "Above X for at least T": excursions above 29.2 V; samples more than 3 s apart break a run, runs closer than 5 s merge,
-- keep merged windows of at least 30 s. The live edge runs the same rule as a provisional alert; this model is the record.
WITH src AS {{ core_input(v) }},
s AS (SELECT scet, eu, eu > 29.2 AS hi, lag(eu > 29.2) OVER w AS prev_hi,
             scet - lag(scet) OVER w > INTERVAL 3 SECOND AS gap
      FROM src WINDOW w AS (ORDER BY scet)),
r AS (SELECT *, sum(CASE WHEN gap OR NOT coalesce(prev_hi, false) THEN 1 ELSE 0 END) OVER (ORDER BY scet) AS run FROM s),
runs AS (SELECT run, min(scet) t0, max(scet) t1, max(eu) vmax, count(*) n FROM r WHERE hi GROUP BY run),
r2 AS (SELECT *, t0 - lag(t1) OVER (ORDER BY t0) AS since_prev FROM runs),
m AS (SELECT *, sum(CASE WHEN since_prev < INTERVAL 5 SECOND THEN 0 ELSE 1 END) OVER (ORDER BY t0) AS win FROM r2),
w AS (SELECT min(t0) t_start, max(t1) t_end, max(vmax) v_max, sum(n) n_samples FROM m GROUP BY win
      HAVING max(t1) - min(t0) >= INTERVAL 30 SECOND)
SELECT date_trunc('day', t_start) AS day, t_start, t_end, epoch(t_end - t_start) AS duration_s, v_max, n_samples,
       (SELECT max(loaded_at) FROM src) AS src_loaded_at
FROM w WHERE date_trunc('day', t_start) IN (SELECT d FROM {{ core_days(v) }})
