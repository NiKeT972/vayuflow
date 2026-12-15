select
    p.pollutant,
    p.display_name,
    p.unit,
    p.averaging_hours,
    p.aqi_method,
    jsonb_agg(
        jsonb_build_object(
            'category', bp.category, 'conc_lo', bp.conc_lo, 'conc_hi', bp.conc_hi,
            'aqi_lo', bp.aqi_lo, 'aqi_hi', bp.aqi_hi
        ) order by bp.aqi_lo
    ) as aqi_breakpoints
from {{ ref('pollutants') }} as p
left join {{ ref('cpcb_aqi_breakpoints') }} as bp using (pollutant)
group by 1, 2, 3, 4, 5
