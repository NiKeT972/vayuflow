-- Station drill-down: one station's hourly PM2.5 for the last 30 days, every source.
SELECT f.observed_hour, f.source, f.value
FROM marts.fact_readings_hourly AS f
WHERE f.station_key = %(station)s
  AND f.pollutant = 'pm25'
  AND f.observed_hour > %(as_of)s - interval '30 days'
  AND f.observed_hour <= %(as_of)s
ORDER BY f.observed_hour
