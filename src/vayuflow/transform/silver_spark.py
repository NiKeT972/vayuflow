"""PySpark silver engine (local mode).

Same contract and same rules as the pandas engine: row-level parsing reuses
:func:`conform.parse_bronze_record` inside a ``flatMap``; dedupe and stuck/spike flags are
Spark window functions over the same thresholds. Output is handed back as pandas because a
silver batch is an hour or a day (thousands of rows), and the Postgres load is a COPY.

At Mumbai's volume (~25 stations x 7 pollutants x 24 h) Spark is overhead, not speed. It is
here to show the job runs unchanged on Spark; measured against pandas in docs/spark.md.
"""

from __future__ import annotations

import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql import types as T  # noqa: N812

from vayuflow.transform import flags as fl
from vayuflow.transform.base import (
    QUARANTINE_COLS,
    READING_COLS,
    WEATHER_COLS,
    SilverOutput,
    bronze_files,
)
from vayuflow.transform.conform import PARSED_FIELDS, WEATHER_RANGES, parse_bronze_record
from vayuflow.transform.station_mapping import Station

BRONZE = T.StructType(
    [
        T.StructField("_source", T.StringType()),
        T.StructField("_entity", T.StringType()),
        T.StructField("_run_id", T.StringType()),
        T.StructField("_request_key", T.StringType()),
        T.StructField("_target_hour", T.TimestampType()),
        T.StructField("_ingested_at", T.TimestampType()),
        T.StructField("_record_index", T.IntegerType()),
        T.StructField("payload", T.StringType()),
        T.StructField("_params", T.StringType()),  # null in files written before Phase 2
    ]
)
_DOUBLE = {"lat", "lon", "value", *WEATHER_RANGES}
_ARRAY = {"flags", "reasons"}
PARSED = T.StructType(
    [f for f in BRONZE.fields if f.name not in ("payload", "_params")]
    + [T.StructField("payload", T.StringType())]
    + [
        T.StructField(
            n,
            T.DoubleType() if n in _DOUBLE
            else T.ArrayType(T.StringType()) if n in _ARRAY
            else T.TimestampType() if n in ("observed_hour", "last_seen")
            else T.StringType(),
        )
        for n in PARSED_FIELDS
    ]
)  # fmt: skip
SERIES = fl.SERIES


def get_spark() -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName("vayuflow-silver")
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )


def _parse_row(r: Any) -> tuple[Any, ...]:
    p = parse_bronze_record(r["_source"], r["_entity"], r["payload"], r["_params"])
    meta = tuple(r[f.name] for f in BRONZE.fields if f.name not in ("payload", "_params"))
    return (*meta, r["payload"], *(p[n] for n in PARSED_FIELDS))


class SparkEngine:
    name = "spark"

    def __init__(self, spark: SparkSession | None = None) -> None:
        self.spark = spark or get_spark()

    def parse(self, lake_root: str | Path, sources: list[str], start: datetime, end: datetime
              ) -> DataFrame:  # fmt: skip
        files = [str(f) for f in bronze_files(lake_root, sources, start, end)]
        if not files:
            return self.spark.createDataFrame([], PARSED)
        raw = self.spark.read.schema(BRONZE).parquet(*files)
        return self.spark.createDataFrame(raw.rdd.map(_parse_row), PARSED).cache()

    def catalogue(self, parsed: DataFrame) -> list[Station]:
        cat = parsed.where(
            ((F.col("kind") == "reference") | (F.col("_source") == "cpcb"))
            & F.col("source_station_id").isNotNull()
        )
        w = Window.partitionBy("_source", "source_station_id").orderBy(F.desc("_ingested_at"))
        # collect() turns timestamps into *naive* datetimes in the driver's local zone; the
        # rest of the pipeline is UTC-aware. Going through epoch seconds is exact anywhere.
        rows = (
            cat.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select("_source", "source_station_id", "station_name", "lat", "lon",
                    F.unix_timestamp("last_seen").alias("last_seen_s"))
            .collect()
        )  # fmt: skip
        return [
            Station(r._source, r.source_station_id, r.station_name or r.source_station_id,
                    r.lat, r.lon,
                    None if r.last_seen_s is None else datetime.fromtimestamp(r.last_seen_s, UTC))
            for r in rows
        ]  # fmt: skip

    def finish(
        self,
        parsed: DataFrame,
        station_keys: dict[tuple[str, str], str],
        history: pd.DataFrame | None,
    ) -> SilverOutput:
        spark = self.spark
        keys = spark.createDataFrame(
            [(s, i, k) for (s, i), k in station_keys.items()],
            "_source string, source_station_id string, station_key string",
        )
        df = (
            parsed.where(F.col("kind") != "reference")
            .join(F.broadcast(keys), ["_source", "source_station_id"], "left")
            .withColumn("station_key", F.when(F.col("kind") == "reading", F.col("station_key")))
        )
        unmapped = (
            (F.col("kind") == "reading") & F.col("station_key").isNull()
            & (F.size("reasons") == 0)
        )  # fmt: skip
        df = df.withColumn(
            "reasons",
            F.when(
                unmapped, F.array_union("reasons", F.array(F.lit("unmapped_station")))
            ).otherwise(F.col("reasons")),
        ).cache()
        bad = F.size("reasons") > 0

        good = df.where(~bad).withColumnsRenamed(
            {"_source": "source", "_request_key": "request_key", "_ingested_at": "ingested_at"}
        )
        rkey = ["station_key", "pollutant", "observed_hour", "source"]
        wkey = ["location_key", "observed_hour"]
        r = good.where("kind = 'reading'")
        w = good.where("kind = 'weather'")
        latest = [F.desc("ingested_at"), F.desc("request_key"), F.desc("_record_index")]
        rn_r = Window.partitionBy(*rkey).orderBy(*latest)
        rn_w = Window.partitionBy(*wkey).orderBy(*latest)
        r = r.withColumn("_rn", F.row_number().over(rn_r)).cache()
        w = w.withColumn("_rn", F.row_number().over(rn_w)).cache()
        readings = self._series_flags(r.where("_rn = 1"), history)

        q = df.where(bad).withColumnsRenamed(
            {"_source": "source", "_request_key": "request_key",
             "_record_index": "record_index", "_entity": "entity", "payload": "raw"}
        )  # fmt: skip

        counts: dict[str, dict[str, int]] = {}

        def tally(frame: DataFrame, col: str, key: str) -> None:
            for row in frame.groupBy(col).count().collect():
                counts.setdefault(
                    row[0],
                    {
                        k: 0
                        for k in (
                            "bronze_rows",
                            "loaded",
                            "quarantined",
                            "duplicates",
                            "reference_rows",
                        )
                    },
                )
                counts[row[0]][key] += int(row["count"])  # fmt: skip

        tally(df, "_source", "bronze_rows")
        tally(r.where("_rn = 1"), "source", "loaded")
        tally(w.where("_rn = 1"), "source", "loaded")
        tally(q, "source", "quarantined")
        tally(r.where("_rn > 1"), "source", "duplicates")
        tally(w.where("_rn > 1"), "source", "duplicates")
        tally(parsed.where("kind = 'reference'"), "_source", "reference_rows")

        out = SilverOutput(
            readings=_to_pandas(readings.select(*READING_COLS)),
            weather=_to_pandas(w.where("_rn = 1").select(*WEATHER_COLS)),
            quarantine=_to_pandas(q.select(*QUARANTINE_COLS)),
            counts=counts,
        )
        for cached in (r, w, df, parsed):  # all four were cached; release them all
            cached.unpersist()
        return out

    def _series_flags(self, batch: DataFrame, history: pd.DataFrame | None) -> DataFrame:
        cols = [*SERIES, "observed_hour", "value"]
        s = batch.withColumn("_hist", F.lit(False))
        if history is not None and not history.empty:
            h = self.spark.createDataFrame(
                history[cols],
                "station_key string, pollutant string, source string, "
                "observed_hour timestamp, value double",
            ).join(batch.select(*SERIES, "observed_hour"), [*SERIES, "observed_hour"], "left_anti")
            s = s.unionByName(h.withColumn("_hist", F.lit(True)), allowMissingColumns=True)

        ts = F.unix_timestamp("observed_hour")
        w = Window.partitionBy(*SERIES).orderBy("observed_hour")
        new_run = (
            F.lag("value").over(w).isNull()
            | (F.col("value") != F.lag("value").over(w))
            | ((ts - F.unix_timestamp(F.lag("observed_hour").over(w))) != 3600)
        ).cast("int")
        s = s.withColumn("_new", new_run).withColumn(
            "_run", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, 0))
        )
        s = s.withColumn("_run_len", F.count(F.lit(1)).over(Window.partitionBy(*SERIES, "_run")))
        wr = (
            Window.partitionBy(*SERIES).orderBy(ts)
            .rangeBetween(-fl.SPIKE_WINDOW_H * 3600, -1)
        )  # fmt: skip
        floor = F.coalesce(
            F.element_at(F.create_map(*[x for p, v in fl.SPIKE_FLOOR.items()
                                        for x in (F.lit(p), F.lit(v))]), F.col("pollutant")),
            F.lit(50.0),
        )  # fmt: skip
        med = F.expr("percentile(value, 0.5)").over(wr)
        cnt = F.count("value").over(wr)
        s = s.withColumn("_med", med).withColumn("_cnt", cnt)
        stuck = F.col("_run_len") >= fl.STUCK_MIN_HOURS
        spike = (
            (F.col("_cnt") >= fl.SPIKE_MIN_POINTS)
            & (F.col("value") > fl.SPIKE_FACTOR * F.col("_med"))
            & (F.col("value") - F.col("_med") >= floor)
        )
        s = s.withColumn(
            "flags",
            F.concat(
                "flags",
                F.when(stuck, F.array(F.lit("stuck"))).otherwise(F.array().cast("array<string>")),
                F.when(spike, F.array(F.lit("spike"))).otherwise(F.array().cast("array<string>")),
            ),
        )
        return s.where(~F.col("_hist"))


def _to_pandas(df: DataFrame) -> pd.DataFrame:
    out = df.toPandas()
    for c in ("observed_hour", "ingested_at"):
        if c in out.columns:
            out[c] = pd.to_datetime(out[c], utc=True)
    for c in ("flags", "reasons"):
        if c in out.columns:
            out[c] = out[c].map(lambda v: [] if v is None else list(v))
    return out
