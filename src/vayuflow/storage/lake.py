"""Bronze Parquet lake on local disk.

Layout: ``{root}/bronze/source={s}/date={YYYY-MM-DD}/hour={HH}/{request_key}.parquet``

Partitioned by the run's *logical* target hour (when we asked), not by observation time,
because bronze stores data as received. Silver works out observation time.

Idempotency: one file per request_key, written to a temp file then ``os.replace``-d into
place (atomic on the same volume). Re-running an hour overwrites the same files, so the
partition never gains duplicates and a crash mid-write never leaves a half file.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from vayuflow.ingest.base import RawPage, canonical_json

BRONZE_SCHEMA = pa.schema(
    [
        pa.field("_source", pa.string(), nullable=False),
        pa.field("_entity", pa.string(), nullable=False),
        pa.field("_run_id", pa.string(), nullable=False),
        pa.field("_request_key", pa.string(), nullable=False),
        pa.field("_target_hour", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("_ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("_record_index", pa.int32(), nullable=False),
        pa.field("payload", pa.string(), nullable=False),  # one raw record, as JSON
        # request params (secrets already removed). OpenAQ hour records don't carry their
        # location id; it lives in the request, so silver needs it.
        pa.field("_params", pa.string(), nullable=True),
    ]
)


class LakeWriter:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def partition_dir(self, source: str, target_hour: datetime) -> Path:
        h = target_hour.astimezone(UTC)
        return self.root / "bronze" / f"source={source}" / f"date={h:%Y-%m-%d}" / f"hour={h:%H}"

    def write(self, page: RawPage, run_id: str, ingested_at: datetime) -> Path | None:
        if not page.records:
            return None
        n = len(page.records)
        table = pa.table(
            {
                "_source": [page.source] * n,
                "_entity": [page.entity] * n,
                "_run_id": [run_id] * n,
                "_request_key": [page.request_key] * n,
                "_target_hour": [page.target_hour] * n,
                "_ingested_at": [ingested_at] * n,
                "_record_index": list(range(n)),
                "payload": [canonical_json(r) for r in page.records],
                "_params": [canonical_json(page.params)] * n,
            },
            schema=BRONZE_SCHEMA,
        )
        out_dir = self.partition_dir(page.source, page.target_hour)
        out_dir.mkdir(parents=True, exist_ok=True)
        final = out_dir / f"{page.request_key}.parquet"
        tmp = out_dir / f".{page.request_key}.parquet.tmp"
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, final)
        return final

    def count_rows(self, source: str | None = None) -> int:
        base = self.root / "bronze"
        pattern = f"source={source}/**/*.parquet" if source else "**/*.parquet"
        return sum(pq.read_metadata(p).num_rows for p in base.glob(pattern))
