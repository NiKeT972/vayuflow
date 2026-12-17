select
    station_key,
    pollutant,
    observed_hour,
    source,
    source_station_id,
    value,
    unit,
    -- CPCB's feed is published sub-indices; only concentrations feed our AQI maths
    case when unit = 'aqi_subindex' then 'subindex' else 'concentration' end as measure,
    flags,
    unit <> 'aqi_subindex' and not (flags && array[
        {%- for f in var('aqi_excluded_flags') %}'{{ f }}'{{ "," if not loop.last }}{% endfor -%}
    ]::text[]) as is_valid_for_aqi,
    run_id,
    request_key,
    ingested_at,
    loaded_at
from {{ source('silver', 'readings_hourly') }}
