-- Bridge: each source's station id -> the canonical station_key, with how it was matched.
-- medium/review rows keep their own key; candidate_station_key is the suggested merge.
select
    source,
    source_station_id,
    station_key,
    source_name,
    match_confidence,
    match_reason,
    candidate_station_key,
    distance_m,
    name_score,
    first_seen,
    last_seen
from {{ ref('stg_silver__station_map') }}
