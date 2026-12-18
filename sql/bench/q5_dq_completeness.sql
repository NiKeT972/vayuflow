-- Hourly DQ check (runs every hour): percent of expected station-hours present in the last 24 h.
WITH active AS (
    SELECT DISTINCT station_key, source FROM silver.readings_hourly
    WHERE observed_hour > %(as_of)s - interval '7 days'),
present AS (
    SELECT count(DISTINCT (station_key, source, observed_hour)) AS n
    FROM silver.readings_hourly
    WHERE observed_hour > %(as_of)s - interval '24 hours' AND observed_hour <= %(as_of)s)
SELECT 100.0 * (SELECT n FROM present) / nullif(24 * (SELECT count(*) FROM active), 0)
