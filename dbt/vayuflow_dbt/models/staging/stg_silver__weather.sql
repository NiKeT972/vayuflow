select
    location_key,
    observed_hour,
    temperature_c,
    relative_humidity_pct,
    wind_speed_kmh,
    wind_direction_deg,
    precipitation_mm,
    boundary_layer_height_m,
    flags,
    run_id,
    ingested_at,
    loaded_at
from {{ source('silver', 'weather_hourly') }}
