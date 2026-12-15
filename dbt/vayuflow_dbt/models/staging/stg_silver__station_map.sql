select
    source,
    source_station_id,
    station_key,
    source_name,
    -- "Colaba, Mumbai - MPCB" -> "Colaba". No ward data is published, so this is the area.
    nullif(trim(split_part(regexp_replace(source_name, '\s*-\s*[A-Z]+\s*$', ''), ',', 1)), '')
        as area,
    lat,
    lon,
    operator,
    match_confidence,
    match_reason,
    candidate_station_key,
    distance_m,
    name_score,
    first_seen,
    last_seen
from {{ source('silver', 'station_map') }}
