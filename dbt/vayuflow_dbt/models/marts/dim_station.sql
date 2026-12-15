-- SCD Type 2 station dimension built from the snapshot. One row per station per version.
-- The first version is back-dated to 1900 so readings observed before the first snapshot
-- still join to a station row.
select
    md5(station_key || '|' || dbt_valid_from::text) as station_sk,
    station_key,
    station_name,
    area,
    lat,
    lon,
    operator,
    case
        when row_number() over (partition by station_key order by dbt_valid_from) = 1
            then timestamptz '1900-01-01 00:00:00+00'
        else dbt_valid_from
    end as valid_from,
    dbt_valid_to as valid_to,
    dbt_valid_to is null as is_current
from {{ ref('snap_station') }}
