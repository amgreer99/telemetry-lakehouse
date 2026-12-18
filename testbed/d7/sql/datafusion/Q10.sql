-- Q10 derived_bus_power, DataFusion dialect
WITH v AS (SELECT t.scet, t.eu FROM telemetry t JOIN dictionary d USING (channel_id) WHERE d.name = 'PWR_BUS_V'),
     i AS (SELECT t.scet, t.eu FROM telemetry t JOIN dictionary d USING (channel_id) WHERE d.name = 'PWR_BUS_I'),
     p AS (SELECT v.scet, v.eu * i.eu AS w FROM v JOIN i USING (scet))
SELECT date_bin(INTERVAL '{q10_bucket_s} seconds', scet, TIMESTAMP '1970-01-01T00:00:00') AS bucket,
       count(*) AS n, avg(w) AS mean_power_w, max(w) AS max_power_w
FROM p GROUP BY 1 ORDER BY bucket
