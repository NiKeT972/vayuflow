-- Analyst query: each station's 5 worst PM2.5 hours in the last 90 days.
SELECT station_key, observed_hour, value
FROM (
    SELECT station_key, observed_hour, value,
           row_number() OVER (PARTITION BY station_key ORDER BY value DESC) AS rn
    FROM marts.fact_readings_hourly
    WHERE pollutant = 'pm25' AND measure = 'concentration'
      AND observed_hour > %(as_of)s - interval '90 days'
) AS ranked
WHERE rn <= 5
ORDER BY station_key, value DESC
