-- One concentration per station x pollutant x hour for AQI maths. CPCB's feed carries
-- published sub-indices, not concentrations (see stg is_valid_for_aqi), so in practice this
-- is OpenAQ's mirror of the same CPCB instruments. If two concentration sources ever overlap,
-- the most recently ingested value wins, deterministically.
-- Rows carrying an excluded soft flag (stuck, low coverage, source-flagged) are left out.
select distinct on (station_key, pollutant, observed_hour)
    station_key,
    pollutant,
    observed_hour,
    source,
    value
from {{ ref('stg_silver__readings') }}
where is_valid_for_aqi
order by station_key, pollutant, observed_hour, ingested_at desc, source
