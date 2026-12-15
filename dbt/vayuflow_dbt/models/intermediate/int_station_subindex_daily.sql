-- CPCB sub-index per station x pollutant x day from the breakpoint table.
select
    d.station_key,
    d.pollutant,
    d.aqi_date,
    d.concentration,
    d.hours_with_data,
    d.meets_min_data,
    case when d.meets_min_data then {{ sub_index('d.concentration', 'bp') }} end as sub_index
from {{ ref('int_station_pollutant_daily') }} as d
left join {{ ref('cpcb_aqi_breakpoints') }} as bp
    on bp.pollutant = d.pollutant
    and d.concentration >= bp.conc_lo
    and (d.concentration < bp.conc_hi or bp.aqi_hi = 500)
