{{ config(materialized='materialized_view') }}
-- Read by the status page: latest hourly AQI per station. A materialized view so the page
-- reads a small precomputed table instead of the window-function model; `dbt build`
-- refreshes it.
select distinct on (h.station_key)
    h.station_key,
    d.station_name,
    d.area,
    d.lat,
    d.lon,
    h.observed_hour,
    h.aqi,
    h.aqi_category,
    h.prominent_pollutant,
    h.pollutants_available
from {{ ref('int_station_aqi_hourly') }} as h
left join {{ ref('dim_station') }} as d
    on d.station_key = h.station_key and d.is_current
order by h.station_key, h.observed_hour desc
