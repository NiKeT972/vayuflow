-- One value per station x pollutant x hour for AQI maths. Facts keep every source; AQI
-- needs a single series, so prefer CPCB (the regulator's own feed) over its OpenAQ mirror.
-- Rows carrying an excluded soft flag (stuck, low coverage, source-flagged) are left out.
select distinct on (station_key, pollutant, observed_hour)
    station_key,
    pollutant,
    observed_hour,
    source,
    value
from {{ ref('stg_silver__readings') }}
where is_valid_for_aqi
order by
    station_key, pollutant, observed_hour,
    case source when 'cpcb' then 0 else 1 end
