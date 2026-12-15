-- Mumbai-wide AQI per hour from every station with a valid hourly AQI.
-- city_aqi is the mean of station AQIs (CPCB's city bulletin convention); max shows the worst.
select
    h.observed_hour,
    h.time_key,
    count(*)::int as stations_reporting,
    round(avg(h.aqi))::int as city_aqi,
    {{ aqi_category('round(avg(h.aqi))') }} as city_aqi_category,
    max(h.aqi) as max_station_aqi,
    (array_agg(h.station_key order by h.aqi desc, h.station_key))[1] as worst_station_key,
    mode() within group (order by h.prominent_pollutant) as prominent_pollutant
from {{ ref('int_station_aqi_hourly') }} as h
group by 1, 2
