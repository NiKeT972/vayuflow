-- Status page: latest AQI for every station (read on every page load).
SELECT station_key, station_name, observed_hour, aqi, aqi_category, prominent_pollutant
FROM marts.mv_status_latest_aqi
ORDER BY aqi DESC NULLS LAST
