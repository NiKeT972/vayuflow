# Spark vs pandas for the silver transform

The silver step (parse bronze, map stations, dedupe, quarantine, stuck/spike flags) has two
engines behind one interface: pandas (the default) and PySpark (`--engine spark`). This page
measures them against each other on the real lake, and says which to use.

## Setup

- **Data:** the real bronze lake, windows ending 2026-12-17 00:00 UTC: 7, 30, 90, 180 and 365
  days (18 k to 1.4 M rows).
- **Same box for both:** the `spark` container (`--profile spark`) with 4 CPUs and 3.5 GB of
  memory; Spark in `local[4]` mode with a 2 GB driver.
- **One engine per process.** A first attempt ran both in one process; the Spark JVM kept its
  heap while pandas ran, which slowed pandas and made Spark look faster at 90 days than it
  is. That result was wrong and is not used here.
- **What's timed:** the engine's own work: parse + station catalogue + finish. The Postgres
  reads before it and the load after it are identical for both and left out. Nothing is
  written to the warehouse.
- **Correctness:** after both runs, the outputs are compared: reconciliation counts, then
  every reading's key, value and flags, row for row.

## Results

| Window | Bronze rows | pandas (s) | Spark (s) | Spark / pandas | Same output |
|---|---:|---:|---:|---:|---|
| 7 d | 18,455 | 10.2 | 32.5 | 3.19x | yes |
| 30 d | 128,919 | 28.4 | 55.9 | 1.97x | yes |
| 90 d | 342,309 | 71.8 | 148.6 | 2.07x | yes |
| 180 d | 667,282 | 231.7 | 256.9 | 1.11x | yes |
| 365 d | 1,405,896 | out of memory | out of memory | - | - |

Spark session start-up, paid once per process: 7.5 s (not in the table).
Raw numbers: [`perf/engines.json`](perf/engines.json).

## What it shows

1. **pandas wins at this scale, by 2-3x on normal batches.** Spark's costs are fixed per
   job: JVM start-up, task scheduling, moving rows between the JVM and Python. They dominate
   when a batch is a few hundred thousand rows.
2. **The gap closes as data grows.** From 90 to 180 days pandas went from 72 s to 232 s
   (3.2x the time for 2x the rows) as it neared the memory limit, while Spark scaled closer to
   linearly. The trend points to a crossover a little past 180 days on this box.
3. **Both hit the same wall at a year.** pandas was OOM-killed at 3.5 GB; Spark's 2 GB driver
   heap ran out. Spark didn't save us here because this engine isn't written to scale out:
   - each bronze row is parsed by a Python function (`rdd.map`), so every row crosses from
     the JVM to Python and back;
   - the output is collected to the driver with `toPandas()` for the Postgres COPY, so the
     driver must hold the whole result, just like pandas.
4. **The fix in production is chunking, not Spark.** The pipeline never transforms a year
   at once: the hourly run handles a few hours and the backfill uses 30-day chunks, the
   window where pandas is 2x faster. That's why pandas stays the default.

## When Spark would win

- Data that doesn't fit one machine's memory, on a real cluster (more executors, not
  `local[4]`).
- An engine rewritten for Spark: parse JSON with Spark SQL (`from_json` and a schema) instead
  of a Python UDF, and write output in parallel (to Parquet or a JDBC sink) instead of
  collecting to the driver. Both remove the bottlenecks in point 3.

## Bugs the comparison caught

- **Naive timestamps from Spark.** `collect()` returns timestamps without a time zone, and
  station matching crashed comparing them with pandas' UTC-aware ones. It only showed on
  windows with stations to match, never in the one-hour test fixture. Fixed by converting
  through epoch seconds; the Spark test now checks the station catalogue too.
- **Cache leak.** The engine cached three intermediate DataFrames and released only one.
  All four are released now.

## Running it

```bash
docker compose --profile spark build spark      # Java 17 + PySpark (~2 GB image)
docker compose --profile spark run --rm spark bench-engines --engines pandas --days 7,30,90,180
docker compose --profile spark run --rm spark bench-engines --engines spark  --days 7,30,90,180
docker compose --profile spark run --rm spark bench-engines --compare
```

CI runs the Spark-matches-pandas test on every push (`spark` job, Java 17), and builds and
smoke-tests the Spark image.
