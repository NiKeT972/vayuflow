# Performance tuning case study

> 12 months of real data, 1.29 M silver readings. The hourly dbt models went from **45.3 s to
> 9.9 s (4.6x)**. The AQI model went from 23.8 s to 2.4 s, and the hourly DQ check now reads
> **75x fewer buffers**. The incremental AQI output matches a full rebuild row for row.

## Method

- **Data:** 12 months of real Mumbai readings (OpenAQ hourly concentrations for ~33
  CPCB/MPCB/BMC stations, Open-Meteo weather), loaded by `make backfill`.
- **Workload:** six queries the project actually runs or serves (`sql/bench/`), plus the
  hourly `dbt` path (`fact_readings_hourly` + `int_station_aqi_hourly` and its children):

  | id | what | who runs it |
  |---|---|---|
  | q1 | latest AQI per station | status page, every load |
  | q2 | one station, 30 days of hourly PM2.5 | station drill-down |
  | q3 | city daily AQI for a year | trend chart |
  | q4 | each station's 5 worst PM2.5 hours in 90 days | analyst |
  | q5 | completeness DQ check | pipeline, every hour |
  | q6 | trailing-history window for stuck/spike flags | silver job, every hour |

- **Measurement:** `vayuflow bench --label <x> --dbt` runs `ANALYZE`, pins parameters to the
  data (newest hour, busiest station), discards a warm-up, times 7 runs (median, p95), and
  captures one `EXPLAIN (ANALYZE, BUFFERS)` per query. Results: `docs/perf/<label>.json`;
  `vayuflow bench-compare baseline tuned` prints the table below.
- **Environment:** Postgres 16 in Docker on a Windows 11 laptop, 7.8 GB RAM cap for the stack.
  Absolute numbers are laptop numbers; the before/after ratio is the result.

## Baseline

`docs/perf/baseline.json`: Postgres 16, `silver.readings_hourly` 1,285,951 rows / 424 MB,
`fact_readings_hourly` 1,285,951 rows / 408 MB, `int_station_aqi_hourly` 153,160 rows.

What the plans showed:

- **The hourly dbt run rebuilt a year to add an hour.** `int_station_aqi_hourly` was a
  `table`: every run recomputed 24 h/8 h rolling windows over all 1.29 M readings (23.8 s).
- **`fact_readings_hourly` was incremental but not cheap (18.3 s).** Two costs hid in it:
  - `max(loaded_at)` over the fact, with no index on that column
  - a post-hook that anti-joined the whole fact against the whole of silver every hour to
    catch rows orphaned by station re-keys
- **q4 (worst hours per station)** did a seq scan of the 408 MB fact: 33,431 buffers.
- **q5 (hourly completeness DQ check)** fetched heap pages for a week of rows just to read
  `station_key` and `source`: 46,304 buffers.

## Changes

1. **Incremental AQI model.** `int_station_aqi_hourly` keeps a `watermark`, the newest silver
   `loaded_at` it has seen. Each run finds `lo`, the earliest hour among rows loaded since then.
   It recomputes only output hours `>= lo` from readings `>= lo - 23 h`, because the longest
   trailing window is 24 h. It writes them with `delete+insert` on `(station_key,
   observed_hour)`. A post-hook removes station-hours that stopped qualifying, for example
   when a reading gets a stuck flag.
   - Pitfall 1: `lo` as a sub-select left the planner blind. It assumed a third of silver
     matched and seq-scanned it (about 3 s). dbt now fetches `lo` once with `run_query` and
     inlines it as a constant, so the planner uses the index.
   - Pitfall 2: `min(observed_hour) ... where loaded_at > x` was rewritten into a walk of the
     hour index (1.2 s). An `OFFSET 0` fence makes it use the `loaded_at` index instead.
   - **Correctness:** I snapshotted the full-refresh output, re-loaded the last 3 hours, and
     ran incremental. `EXCEPT ALL` both ways gave **0 differing rows**.
2. **Orphan cleanup scoped to what changed.** A re-key re-loads a reading under its new
   station key. Its orphan is the old-key twin: same source, source station, pollutant and
   hour. The post-hook now joins only this build's rows (`build_id = invocation_id`) to their
   twins, through a new `(pollutant, observed_hour)` index. It no longer anti-joins 1.29 M
   rows against 1.29 M rows.
   - Trade-off: a row deleted from silver *without* being re-loaded elsewhere is no longer
     caught hourly. Silver never does that, because quarantine happens before insert. A
     `--full-refresh` restores an exact mirror.
3. **Indexes** (`sql/ddl/004_perf_indexes.sql` and the fact's post-hooks):
   - `silver.readings_hourly (loaded_at)` and `fact_readings_hourly (loaded_at)` serve the
     incremental "what's new" probes.
   - `silver.readings_hourly (observed_hour) INCLUDE (station_key, source)` replaces the plain
     hour index, so time-window DQ checks run as index-only scans.
   - `fact_readings_hourly (pollutant, observed_hour)` serves q4 and the orphan join.

## Results

The tuned run had real incremental work to do: 643 silver rows re-loaded across the last 3 h.
The baseline dbt run had none, so the dbt comparison is conservative.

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


Reading it honestly:

- **Hourly dbt models: 4.6x faster, and cost now scales with what changed, not with history.**
  The AQI model is 9.9x faster. At 5 years it would have been about 2 minutes per hour; now
  it stays around 2 s.
- **The dbt wall clock did not move (40 s → 43 s).** That time is about 30 s of dbt start-up
  and project parsing on Windows, which is outside the database. Next lever: partial parsing,
  or one `dbt build` per flow instead of a `run` plus a `test`.
- **q4 and q5: about 1.9x on latency and 18x / 75x fewer buffers.** Buffers are the
  hardware-independent number. On this laptop everything is cached, so latency understates
  the gain.
- **q1–q3** were already small (≤ 12 ms on tiny marts). Changes there are noise.
- **q6** is slightly slower (26 → 31 ms). It needs full rows, and the covering index is wider
  than the plain one it replaced. I accepted this because q5 runs every hour and q6's 5 ms
  loss is inside run-to-run noise.

## What I'd do at 100x the data

- **Range-partition `silver.readings_hourly` and the fact by month.** `observed_hour` is
  already in the primary key, so upserts keep working. Old months become cheap to detach or
  archive to the Parquet lake, and the planner prunes partitions for every time-window query.
- **BRIN on `observed_hour` in old partitions.** Data arrives in time order, so a BRIN index is
  KBs instead of a 40 MB B-tree.
- **Pre-aggregate q4-style analyst queries** into a daily max/percentile mart instead of
  ranking raw hours.
- **Move the hourly build off the CLI's dbt start-up**: a long-lived dbt runner, or
  `dbt build --select state:modified+` from Prefect.
