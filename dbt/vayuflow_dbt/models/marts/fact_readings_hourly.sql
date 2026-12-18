{{
    config(
        materialized='incremental',
        unique_key=['station_key', 'pollutant', 'observed_hour', 'source'],
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        post_hook=[
            "create unique index if not exists fact_readings_hourly_nk
                on {{ this }} (station_key, pollutant, observed_hour, source)",
            "create index if not exists fact_readings_hourly_time_idx
                on {{ this }} (time_key)",
            "create index if not exists fact_readings_hourly_pollutant_hour_idx
                on {{ this }} (pollutant, observed_hour)",
            "create index if not exists fact_readings_hourly_loaded_at_idx
                on {{ this }} (loaded_at)",
            "{{ delete_orphans(this, source('silver', 'readings_hourly'),
                ['station_key', 'pollutant', 'observed_hour', 'source']) }}"
        ]
    )
}}
-- Grain: station x pollutant x hour x source (every source kept). Incremental on silver's
-- loaded_at, so a re-run only touches rows silver changed; the natural-key unique index
-- makes duplicates impossible. Rows re-keyed in silver are picked up (loaded_at bumped) and
-- their old-key twins removed by delete_orphans.
select
    r.station_key,
    s.station_sk,
    r.pollutant,
    {{ time_key('r.observed_hour') }} as time_key,
    r.observed_hour,
    r.source,
    r.source_station_id,
    r.value,
    r.unit,
    r.measure,
    r.flags,
    r.is_valid_for_aqi,
    r.ingested_at,
    r.run_id,
    r.loaded_at,
    '{{ invocation_id }}'::text as build_id
from {{ ref('stg_silver__readings') }} as r
left join {{ ref('dim_station') }} as s
    on s.station_key = r.station_key
    and r.observed_hour >= s.valid_from
    and r.observed_hour < coalesce(s.valid_to, 'infinity')
{% if is_incremental() %}
where r.loaded_at > (select coalesce(max(loaded_at), '-infinity') from {{ this }})
{% endif %}
