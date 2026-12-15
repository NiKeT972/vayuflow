-- One row per station_key with its attributes. The anchor (CPCB) row wins; a station seen
-- only in OpenAQ uses its own row. Feeds the SCD2 snapshot behind dim_station.
with ranked as (
    select
        *,
        row_number() over (
            partition by station_key
            order by
                case match_confidence
                    when 'manual' then 0 when 'anchor' then 1 when 'high' then 2 else 3
                end,
                source, source_station_id
        ) as rn
    from {{ ref('stg_silver__station_map') }}
)

select
    station_key,
    source_name as station_name,
    area,
    lat,
    lon,
    coalesce(operator, 'UNKNOWN') as operator
from ranked
where rn = 1
