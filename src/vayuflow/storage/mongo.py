"""Bronze raw-response store in MongoDB.

One document per HTTP response in ``raw_<source>``, payload untouched. ``_id`` is the
request_key, so ``replace_one(upsert=True)`` makes re-runs idempotent.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pymongo import ASCENDING, MongoClient
from pymongo.database import Database

from vayuflow.ingest.base import RawPage


def connect(uri: str, db: str, *, timeout_ms: int = 5000) -> Database[Any]:
    client: MongoClient[Any] = MongoClient(
        uri, serverSelectionTimeoutMS=timeout_ms, tz_aware=True, appname="vayuflow"
    )
    client.admin.command("ping")  # fail fast if Mongo is down
    return client[db]


class NullSink:
    """No MongoDB configured: bronze is the Parquet lake alone (the hosted run)."""

    def land(self, page: RawPage, run_id: str, ingested_at: datetime) -> str:
        return page.request_key

    def count(self, source: str) -> int:
        return 0


def make_sink(uri: Any, db: str) -> MongoSink | NullSink:
    """A MongoSink for MONGO_URI, or a NullSink when it is blank."""
    if uri is None or not uri.get_secret_value():
        return NullSink()
    return MongoSink(connect(uri.get_secret_value(), db))


class MongoSink:
    def __init__(self, db: Database[Any]) -> None:
        self.db = db
        self._indexed: set[str] = set()

    def _collection(self, source: str) -> Any:
        name = f"raw_{source}"
        coll = self.db[name]
        if name not in self._indexed:
            coll.create_index([("_target_hour", ASCENDING)])
            coll.create_index([("_run_id", ASCENDING)])
            self._indexed.add(name)
        return coll

    def land(self, page: RawPage, run_id: str, ingested_at: datetime) -> str:
        doc = {
            "_id": page.request_key,
            "_source": page.source,
            "_entity": page.entity,
            "_run_id": run_id,
            "_ingested_at": ingested_at,
            "_target_hour": page.target_hour,
            "_request": {"endpoint": page.endpoint, "params": page.params},
            "_http_status": page.http_status,
            "_latency_ms": page.latency_ms,
            "_content_hash": page.content_hash,
            "_record_count": len(page.records),
            "payload": page.payload,
        }
        self._collection(page.source).replace_one({"_id": doc["_id"]}, doc, upsert=True)
        return page.request_key

    def count(self, source: str) -> int:
        return int(self.db[f"raw_{source}"].count_documents({}))
