-- Daily concentration per station x pollutant x IST day, using CPCB's averaging rules:
--   PM2.5, PM10, NO2, SO2, NH3: 24-hour mean
--   CO, O3: maximum of the 8-hour running means (each window needs >= aqi_min_hours_8h hours)
-- meets_min_data: at least aqi_min_hours_daily hours of data that day (CPCB: 16 of 24).
with readings as (
    select * from {{ ref('int_readings_preferred') }}
),

running_8h as (
    select
        station_key,
        pollutant,
        observed_hour,
        avg(value) over w as mean_8h,
        count(*) over w as hours_8h
    from readings
    where pollutant in ('co', 'o3')
    window w as (
        partition by station_key, pollutant
        order by observed_hour
        range between interval '7 hours' preceding and current row
    )
),

daily_8h as (
    select
        station_key,
        pollutant,
        {{ aqi_date('observed_hour') }} as aqi_date,
        max(mean_8h) filter (where hours_8h >= {{ var('aqi_min_hours_8h') }}) as concentration,
        count(*) as hours_with_data
    from running_8h
    group by 1, 2, 3
),

daily_24h as (
    select
        station_key,
        pollutant,
        {{ aqi_date('observed_hour') }} as aqi_date,
        avg(value) as concentration,
        count(*) as hours_with_data
    from readings
    where pollutant not in ('co', 'o3')
    group by 1, 2, 3
),

unioned as (
    select * from daily_24h
    union all
    select * from daily_8h
)

select
    station_key,
    pollutant,
    aqi_date,
    concentration,
    hours_with_data,
    hours_with_data >= {{ var('aqi_min_hours_daily') }} and concentration is not null
        as meets_min_data
from unioned
