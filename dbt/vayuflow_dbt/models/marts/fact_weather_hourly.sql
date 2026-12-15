{{
    config(
        materialized='incremental',
        unique_key=['location_key', 'observed_hour'],
        incremental_strategy='delete+insert',
        post_hook=[
            "create unique index if not exists fact_weather_hourly_nk
                on {{ this }} (location_key, observed_hour)"
        ]
    )
}}
select
    location_key,
    {{ time_key('observed_hour') }} as time_key,
    observed_hour,
    temperature_c,
    relative_humidity_pct,
    wind_speed_kmh,
    wind_direction_deg,
    precipitation_mm,
    boundary_layer_height_m,
    flags,
    ingested_at,
    run_id,
    loaded_at
from {{ ref('stg_silver__weather') }}
{% if is_incremental() %}
where loaded_at > (select coalesce(max(loaded_at), '-infinity') from {{ this }})
{% endif %}
