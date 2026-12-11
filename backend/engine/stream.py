"""Event stream facade: Synthetic Factory → stream → Bronze.

`DATAFORGE_STREAM_BACKEND` selects the transport:

* `mongo` (lite, default): a Kafka-style log on a capped Mongo collection —
  producers append immutable events, the consumer drains them in natural `_id`
  order into Bronze, tracking offsets and lag in `stream_status`.
* `kafka`: Apache Kafka (or Azure Event Hubs over the Kafka protocol) via
  aiokafka — see engine/kafka_stream.py.

Callers always use `publish_events`, `drain`, `stream_overview`, `ensure_capped`
(= ensure the backend is ready), `start` and `stop` from this module.
Topics: customers | suppliers | products | orders | shipments | payments | incidents | telemetry.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any

from bson import ObjectId
from pymongo.errors import BulkWriteError

from lib.db import db
from lib.settings import get_settings

logger = logging.getLogger(__name__)

CAP_BYTES = 512 * 1024 * 1024  # 512 MB ring buffer
BATCH = 2000


def _kafka() -> bool:
    return get_settings().stream_backend == "kafka"


async def start() -> None:
    """Open long-lived clients (Kafka producer/consumer). No-op for the Mongo backend."""
    if _kafka():
        from engine import kafka_stream
        await kafka_stream.start()


async def stop() -> None:
    if _kafka():
        from engine import kafka_stream
        await kafka_stream.stop()


async def ensure_capped() -> None:
    """Make the active backend ready: Kafka topics, or the capped Mongo collection."""
    if _kafka():
        from engine import kafka_stream
        await kafka_stream.ensure_topics()
        return
    await _ensure_capped_mongo()


async def publish_events(events: list[dict]) -> int:
    """Producer path. Returns number of events accepted by the backend."""
    if _kafka():
        from engine import kafka_stream
        return await kafka_stream.publish_events(events)
    return await _mongo_publish(events)


async def drain(limit: int = BATCH) -> int:
    """Consumer path: land unconsumed events in Bronze. Returns count landed."""
    if _kafka():
        from engine import kafka_stream
        return await kafka_stream.drain(limit)
    return await _mongo_drain(limit)


async def stream_overview() -> dict:
    if _kafka():
        from engine import kafka_stream
        return await kafka_stream.stream_overview()
    out = await _mongo_overview()
    out["backend"] = "mongo"
    return out


async def land_bronze(bronze_docs: list[dict]) -> int:
    """Idempotent Bronze landing shared by every backend (unique event_id ⇒ at-least-once is safe)."""
    if not bronze_docs:
        return 0
    try:
        await db.bronze_events.insert_many(bronze_docs, ordered=False)
        return len(bronze_docs)
    except BulkWriteError as exc:
        errs = exc.details.get("writeErrors", [])
        dupes = [e for e in errs if e.get("code") == 11000]
        if len(dupes) != len(errs):
            raise
        if dupes and len(dupes) < len(bronze_docs):
            logger.warning("bronze landing: %s/%s were replays", len(dupes), len(bronze_docs))
        return len(bronze_docs) - len(dupes)


def bronze_doc(ev: dict, via_stream: bool, now: datetime) -> dict:
    return {
        "event_id": ev["event_id"],
        "topic": ev["topic"],
        "type": ev["type"],
        "entity_id": ev.get("entity_id", ""),
        "payload": ev["payload"],
        "occurred_at": ev.get("occurred_at"),
        "seed": ev.get("seed", ""),
        "via_stream": via_stream,
        "ingested_at": now,
    }


# ------------------------------------------------------------------ mongo backend
async def _ensure_capped_mongo() -> None:
    """Create the capped event_stream collection once (idempotent)."""
    names = await db.list_collection_names()
    if "event_stream" not in names:
        try:
            await db.create_collection("event_stream", capped=True, size=CAP_BYTES)
            logger.info("created capped collection event_stream (%d bytes)", CAP_BYTES)
        except NotImplementedError:  # in-memory test Mongo has no capped collections
            await db.create_collection("event_stream")
        except Exception as exc:  # created concurrently by the other worker
            if "NamespaceExists" not in str(exc):
                raise


async def _status_doc() -> dict:
    doc = await db.stream_status.find_one({"_id": "stream"}) or {}
    doc.setdefault("events_total", 0)
    doc.setdefault("events_consumed", 0)
    doc.setdefault("last_consumed_id", None)
    doc.setdefault("updated_at", None)
    return doc


async def _mongo_publish(events: list[dict]) -> int:
    """Append events to the capped stream. Returns number appended."""
    if not events:
        return 0
    now = datetime.now(timezone.utc)
    docs = []
    for ev in events:
        docs.append({
            "event_id": ev["id"],
            "topic": ev["topic"],
            "type": ev["type"],
            "entity_id": ev.get("entity_id", ""),
            "payload": ev["payload"],
            "occurred_at": ev.get("occurred_at", now),
            "seed": ev.get("seed", ""),
            "produced_at": now,
        })
    for i in range(0, len(docs), BATCH):
        chunk = docs[i:i + BATCH]
        try:
            await db.event_stream.insert_many(chunk, ordered=False)
        except BulkWriteError as exc:  # capped eviction race — keep what landed
            logger.warning("stream insert partial: %s details=%s", exc, len(exc.details.get("writeErrors", [])))
    await db.stream_status.update_one(
        {"_id": "stream"},
        {"$inc": {"events_total": len(docs)}, "$set": {"updated_at": now}},
        upsert=True,
    )
    return len(docs)


async def _mongo_drain(limit: int = BATCH) -> int:
    """Move unconsumed events into Bronze. Returns count drained."""
    status = await _status_doc()
    last_raw = status.get("last_consumed_id")
    query: dict[str, Any] = {"_id": {"$gt": ObjectId(last_raw)}} if last_raw else {}
    cursor = db.event_stream.find(query).sort("_id", 1).limit(limit)
    events = await cursor.to_list(limit)
    if not events:
        await db.stream_status.update_one(
            {"_id": "stream"}, {"$set": {"consumer_lag": 0, "checked_at": datetime.now(timezone.utc)}})
        return 0

    now = datetime.now(timezone.utc)
    await land_bronze([bronze_doc(ev, True, now) for ev in events])
    max_oid = max(ev["_id"] for ev in events)
    consumed = status["events_consumed"] + len(events)
    await db.stream_status.update_one(
        {"_id": "stream"},
        {"$set": {
            "last_consumed_id": str(max_oid),
            "events_consumed": consumed,
            "consumer_lag": max(0, status["events_total"] - consumed),
            "last_consumed_at": now,
        }},
        upsert=True,
    )
    return len(events)


async def _mongo_overview() -> dict:
    status = await _status_doc()
    total_docs = await db.event_stream.estimated_document_count()
    topics = await db.event_stream.aggregate([
        {"$group": {"_id": "$topic", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]).to_list(20)
    recent = await db.event_stream.find({}, {"payload": 0}).sort("_id", -1).limit(12).to_list(12)
    status["stream_retained"] = total_docs
    status["topics"] = topics
    status["recent"] = [{**ev, "_id": str(ev["_id"])} for ev in recent]
    status.pop("_id", None)
    return status
