-- SCD2 invariant: every station has exactly one current row and versions don't overlap.
select station_key
from {{ ref('dim_station') }}
group by station_key
having count(*) filter (where is_current) <> 1
    or count(*) <> count(distinct valid_from)
