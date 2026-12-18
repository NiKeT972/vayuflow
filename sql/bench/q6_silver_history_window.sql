-- Silver job (runs every hour): trailing history for stuck/spike flags.
SELECT station_key, pollutant, source, observed_hour, value
FROM silver.readings_hourly
WHERE observed_hour >= %(as_of)s - interval '30 hours' AND observed_hour < %(as_of)s
