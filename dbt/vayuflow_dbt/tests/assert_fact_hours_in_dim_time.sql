-- Referential integrity on the time dimension for both facts.
select f.time_key from {{ ref('fact_readings_hourly') }} as f
left join {{ ref('dim_time') }} as t using (time_key) where t.time_key is null
union all
select f.time_key from {{ ref('fact_weather_hourly') }} as f
left join {{ ref('dim_time') }} as t using (time_key) where t.time_key is null
