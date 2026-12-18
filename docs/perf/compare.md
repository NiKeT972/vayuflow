| query | baseline median ms | tuned median ms | speed-up | buffers baseline -> tuned |
|---|---:|---:|---:|---|
| q1_status_latest | 1.82 | 2.0 | 0.9x | 1 -> 1 |
| q2_station_trend_30d | 3.86 | 4.3 | 0.9x | 38 -> 43 |
| q3_city_daily_year | 11.44 | 11.82 | 1.0x | 139 -> 139 |
| q4_worst_hours_90d | 268.23 | 138.9 | 1.9x | 33431 -> 1861 |
| q5_dq_completeness | 68.33 | 36.11 | 1.9x | 46304 -> 622 |
| q6_silver_history_window | 26.44 | 31.41 | 0.8x | 5240 -> 3759 |
| dbt hourly path, wall incl. start-up (s) | 40.1 | 43.2 | 0.9x | |
| dbt model int_station_aqi_hourly (s) | 23.8 | 2.4 | 9.9x | |
| dbt model fact_readings_hourly (s) | 18.3 | 4.4 | 4.2x | |
| dbt model fact_aqi_crosscheck (s) | 1.4 | 0.9 | 1.6x | |
| dbt model agg_city_aqi_hourly (s) | 0.9 | 1.1 | 0.8x | |
| dbt model mv_status_latest_aqi (s) | 0.9 | 1.1 | 0.8x | |
| dbt models, total (s) | 45.3 | 9.9 | 4.6x | |
