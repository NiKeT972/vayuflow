-- Hourly time dimension covering every hour with data (plus a day either side).
-- Keys are UTC; IST columns are for display and for the AQI day.
with bounds as (
    select
        date_trunc('day', min(h)) - interval '1 day' as lo,
        date_trunc('day', max(h)) + interval '2 days' as hi
    from (
        select observed_hour as h from {{ ref('stg_silver__readings') }}
        union all
        select observed_hour from {{ ref('stg_silver__weather') }}
    ) as x
),

hours as (
    select generate_series(lo, hi - interval '1 hour', interval '1 hour') as hour_utc
    from bounds
)

select
    {{ time_key('hour_utc') }} as time_key,
    hour_utc,
    (hour_utc at time zone 'UTC')::date as date_utc,
    extract(hour from hour_utc at time zone 'UTC')::int as hour_of_day_utc,
    {{ aqi_date('hour_utc') }} as date_ist,
    extract(hour from {{ to_ist('hour_utc') }})::int as hour_of_day_ist,
    extract(isodow from {{ to_ist('hour_utc') }})::int as iso_dow_ist,
    extract(isodow from {{ to_ist('hour_utc') }}) in (6, 7)
        as is_weekend_ist,
    extract(month from {{ to_ist('hour_utc') }})::int as month_ist,
    extract(year from {{ to_ist('hour_utc') }})::int as year_ist
from hours
