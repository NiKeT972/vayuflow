select
    station_key,
    pollutant,
    observed_hour,
    source,
    source_station_id,
    value,
    unit,
    flags,
    not (flags && array[
        {%- for f in var('aqi_excluded_flags') %}'{{ f }}'{{ "," if not loop.last }}{% endfor -%}
    ]::text[]) as is_valid_for_aqi,
    run_id,
    request_key,
    ingested_at,
    loaded_at
from {{ source('silver', 'readings_hourly') }}
