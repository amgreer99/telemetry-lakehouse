-- Q10 derived_bus_power, Trino dialect. Trino does not qualify USING columns.
WITH v AS (SELECT t.scet, t.eu FROM telemetry t JOIN dictionary d USING (channel_id) WHERE d.name = 'PWR_BUS_V'),
     i AS (SELECT t.scet, t.eu FROM telemetry t JOIN dictionary d USING (channel_id) WHERE d.name = 'PWR_BUS_I'),
     p AS (SELECT scet, v.eu * i.eu AS w FROM v JOIN i USING (scet))
SELECT date_add('second', date_diff('second', TIMESTAMP '1970-01-01 00:00:00.000000', scet) / {q10_bucket_s} * {q10_bucket_s}, TIMESTAMP '1970-01-01 00:00:00.000000') AS bucket,
       count(*) AS n, avg(w) AS mean_power_w, max(w) AS max_power_w
FROM p GROUP BY 1 ORDER BY bucket
