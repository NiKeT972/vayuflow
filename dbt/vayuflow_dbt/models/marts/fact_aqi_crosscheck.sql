{{ config(materialized='table') }}
-- Our AQI (computed from OpenAQ concentrations with CPCB's rules) vs the AQI CPCB itself
-- publishes for the same station and hour (max of its per-pollutant sub-indices, under the
-- same >= 3 pollutants incl. PM2.5/PM10 rule). Agreement validates the AQI maths end to end;
-- a widening gap means a unit, timestamp or breakpoint problem upstream.
with published as (
    select
        station_key,
        observed_hour,
        max(value) as published_aqi,
        count(*) as n_pollutants,
        bool_or(pollutant in ('pm25', 'pm10')) as has_pm
    from {{ ref('stg_silver__readings') }}
    where measure = 'subindex'
    group by station_key, observed_hour
)

select
    p.station_key,
    {{ time_key('p.observed_hour') }} as time_key,
    p.observed_hour,
    p.published_aqi,
    c.aqi as computed_aqi,
    c.aqi - p.published_aqi as aqi_diff,
    abs(c.aqi - p.published_aqi) as abs_diff
from published as p
join {{ ref('int_station_aqi_hourly') }} as c
    on c.station_key = p.station_key and c.observed_hour = p.observed_hour
where p.n_pollutants >= {{ var('aqi_min_pollutants') }} and p.has_pm
