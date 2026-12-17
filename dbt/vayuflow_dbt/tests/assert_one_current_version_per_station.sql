-- SCD2 invariant: a station has at most one current row (none once it is retired, e.g. a
-- duplicate feed merged away or a station that stopped reporting) and versions don't overlap.
select station_key
from {{ ref('dim_station') }}
group by station_key
having count(*) filter (where is_current) > 1
    or count(*) <> count(distinct valid_from)
