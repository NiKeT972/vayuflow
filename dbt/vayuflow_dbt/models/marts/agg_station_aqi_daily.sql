-- Daily AQI per station (IST day) with CPCB's rules: sub-indices from 24 h means (8 h max
-- for CO/O3), each needing 16 h of data; AQI = max sub-index, published only when >= 3
-- pollutants have one and one of them is PM2.5 or PM10. Every station-day with any data is
-- kept, so a null AQI shows why (pollutants_available, has_pm).
with s as (
    select * from {{ ref('int_station_subindex_daily') }}
),

summary as (
    select
        station_key,
        aqi_date,
        count(sub_index) as pollutants_available,
        coalesce(bool_or(pollutant in ('pm25', 'pm10') and sub_index is not null), false)
            as has_pm,
        max(sub_index) as max_sub_index
        {%- for p in ['pm25', 'pm10', 'no2', 'so2', 'co', 'o3', 'nh3'] %},
        max(sub_index) filter (where pollutant = '{{ p }}') as {{ p }}_sub_index
        {%- endfor %}
    from s
    group by 1, 2
),

prominent as (
    select distinct on (station_key, aqi_date)
        station_key, aqi_date, pollutant as prominent_pollutant
    from s
    where sub_index is not null
    order by station_key, aqi_date, sub_index desc, pollutant
)

select
    sm.station_key,
    sm.aqi_date,
    case when sm.is_valid then sm.max_sub_index end as aqi,
    {{ aqi_category('case when sm.is_valid then sm.max_sub_index end') }} as aqi_category,
    case when sm.is_valid then p.prominent_pollutant end as prominent_pollutant,
    sm.pollutants_available::int as pollutants_available,
    sm.has_pm,
    sm.is_valid
    {%- for p in ['pm25', 'pm10', 'no2', 'so2', 'co', 'o3', 'nh3'] %},
    sm.{{ p }}_sub_index
    {%- endfor %}
from (
    select
        *,
        pollutants_available >= {{ var('aqi_min_pollutants') }} and has_pm as is_valid
    from summary
) as sm
left join prominent as p using (station_key, aqi_date)
