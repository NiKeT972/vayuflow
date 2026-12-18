{{
    config(
        materialized='incremental',
        unique_key=['station_key', 'observed_hour'],
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        post_hook=[
            "create unique index if not exists int_station_aqi_hourly_pk
                on {{ this }} (station_key, observed_hour)",
            "{% if is_incremental() %}
             delete from {{ this }} where build_id <> '{{ invocation_id }}'
                 and observed_hour >= (select min(observed_hour) from {{ this }}
                                       where build_id = '{{ invocation_id }}')
             {% endif %}"
        ]
    )
}}
{#- Incremental: rebuild only hours whose trailing windows can have changed. lo = earliest
    observed_hour among silver rows loaded after the last build's watermark; output hours
    >= lo are recomputed from readings >= lo - 23 h (start of the longest, 24 h, window).
    Station-hours that no longer qualify are removed by the post-hook. -#}
{#- lo is fetched once and inlined as a constant: as a sub-select the planner cannot
    estimate the hour filter and seq-scans silver. OFFSET 0 stops min() being rewritten
    into a walk of the hour index. -#}
{% set lo = "'infinity'::timestamptz" %}
{% if is_incremental() and execute %}
    {% set lo_epoch = run_query(
        "select extract(epoch from min(observed_hour)) from (select observed_hour from "
        ~ ref('stg_silver__readings') ~ " where loaded_at > (select coalesce(max(watermark),"
        ~ " '-infinity') from " ~ this ~ ") offset 0) as changed"
    ).columns[0].values()[0] %}
    {% if lo_epoch is not none %}{% set lo = "to_timestamp(" ~ lo_epoch ~ ")" %}{% endif %}
{% endif %}
-- Hourly "current AQI" per station, the way CPCB's dashboard shows it: at each hour, the
-- trailing 24-hour mean (PM/NO2/SO2/NH3, >= 16 h) or trailing 8-hour mean (CO/O3, >= 6 h)
-- converted to a sub-index; AQI = max sub-index if >= 3 pollutants incl. PM2.5 or PM10.
with readings as (
    select * from {{ ref('int_readings_preferred') }}
    {% if is_incremental() %}where observed_hour >= {{ lo }} - interval '23 hours'{% endif %}
),

trailing_means as (
    select
        station_key,
        pollutant,
        observed_hour,
        case when pollutant in ('co', 'o3') then avg_8h else avg_24h end as concentration,
        case
            when pollutant in ('co', 'o3') then n_8h >= {{ var('aqi_min_hours_8h') }}
            else n_24h >= {{ var('aqi_min_hours_daily') }}
        end as meets_min_data
    from (
        select
            *,
            avg(value) over w24 as avg_24h, count(*) over w24 as n_24h,
            avg(value) over w8 as avg_8h, count(*) over w8 as n_8h
        from readings
        window
            w24 as (partition by station_key, pollutant order by observed_hour
                    range between interval '23 hours' preceding and current row),
            w8 as (partition by station_key, pollutant order by observed_hour
                   range between interval '7 hours' preceding and current row)
    ) as w
),

sub as (
    select
        t.station_key,
        t.pollutant,
        t.observed_hour,
        {{ sub_index('t.concentration', 'bp') }} as sub_index
    from trailing_means as t
    join {{ ref('cpcb_aqi_breakpoints') }} as bp
        on bp.pollutant = t.pollutant
        and t.concentration >= bp.conc_lo
        and (t.concentration < bp.conc_hi or bp.aqi_hi = 500)
    where t.meets_min_data
),

ranked as (
    select
        *,
        row_number() over (
            partition by station_key, observed_hour order by sub_index desc, pollutant
        ) as rn,
        count(*) over (partition by station_key, observed_hour) as n_pollutants,
        bool_or(pollutant in ('pm25', 'pm10'))
            over (partition by station_key, observed_hour) as has_pm
    from sub
)

select
    station_key,
    observed_hour,
    {{ time_key('observed_hour') }} as time_key,
    sub_index as aqi,
    {{ aqi_category('sub_index') }} as aqi_category,
    pollutant as prominent_pollutant,
    n_pollutants::int as pollutants_available,
    (select max(loaded_at) from {{ ref('stg_silver__readings') }}) as watermark,
    '{{ invocation_id }}'::text as build_id
from ranked
where rn = 1
    and n_pollutants >= {{ var('aqi_min_pollutants') }}
    and has_pm
    {% if is_incremental() %}and observed_hour >= {{ lo }}{% endif %}
