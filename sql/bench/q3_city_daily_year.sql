-- City trend: daily mean and worst station AQI across Mumbai for the past year.
SELECT aqi_date, round(avg(aqi)) AS city_avg_aqi, max(aqi) AS worst_station_aqi,
       count(*) FILTER (WHERE is_valid) AS stations_reporting
FROM marts.agg_station_aqi_daily
WHERE aqi_date > (%(as_of)s - interval '365 days')::date
GROUP BY aqi_date
ORDER BY aqi_date
