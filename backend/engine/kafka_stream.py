"""Apache Kafka / Azure Event Hubs stream backend (aiokafka).

* One topic per entity: `<prefix><topic>` (e.g. `dataforge.orders`), keyed by
  entity id so every event of an entity lands in one partition (ordering per entity).
* Producer: acks=all, idempotence (configurable — turn off for Event Hubs tiers that
  don't support it), JSON values, ISO-8601 timestamps.
* Consumer group `KAFKA_CONSUMER_GROUP`, auto-commit OFF: offsets are committed only
  after the batch has landed in Bronze, so a crash replays (at-least-once) and the
  unique `event_id` index on Bronze makes the replay idempotent (effectively-once).
* Telemetry in Mongo `stream_status` (same fields as the Mongo backend, so the UI,
  agents and reports are backend-agnostic). Lag is the real Kafka lag
  (high-watermark − committed position, summed over assigned partitions).

Azure Event Hubs: KAFKA_BOOTSTRAP_SERVERS=<ns>.servicebus.windows.net:9093,
KAFKA_SECURITY_PROTOCOL=SASL_SSL, KAFKA_SASL_MECHANISM=PLAIN,
KAFKA_SASL_USERNAME=$ConnectionString, KAFKA_SASL_PASSWORD=<connection string>,
KAFKA_IDEMPOTENCE=false, KAFKA_COMPRESSION=none.

Aiven for Apache Kafka (free tier: max 5 topics x 2 partitions, client-certificate auth):
KAFKA_TOPIC_LAYOUT=grouped (4 topics: master, orders, fulfilment, ops),
KAFKA_TOPIC_PARTITIONS=2, KAFKA_SECURITY_PROTOCOL=SSL and the three PEM files from the
Aiven console as text: KAFKA_SSL_CA (ca.pem), KAFKA_SSL_CERT (service.cert),
KAFKA_SSL_KEY (service.key) — or file paths in KAFKA_SSL_CAFILE/_CERTFILE/_KEYFILE.
Every record carries its entity `topic`, so grouped topics decode exactly like per-entity ones.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import ssl
from datetime import datetime, timezone
from typing import Any

from lib.db import db
from lib.settings import get_settings

logger = logging.getLogger(__name__)

TOPICS = ("customers", "suppliers", "products", "orders", "shipments", "payments", "incidents", "telemetry")

# KAFKA_TOPIC_LAYOUT=grouped → fewer Kafka topics for small managed clusters (Aiven free tier).
TOPIC_GROUPS = {
    "customers": "master", "suppliers": "master", "products": "master",
    "orders": "orders",
    "shipments": "fulfilment", "payments": "fulfilment",
    "incidents": "ops", "telemetry": "ops",
}


def _grouped() -> bool:
    return os.environ.get("KAFKA_TOPIC_LAYOUT", "per-entity").strip().lower() == "grouped"


def kafka_topic_for(entity_topic: str) -> str:
    """Entity topic (e.g. 'payments') → Kafka topic name for the active layout."""
    name = TOPIC_GROUPS.get(entity_topic, "ops") if _grouped() else entity_topic
    return f"{get_settings().kafka_topic_prefix}{name}"


_producer: Any = None
_consumer: Any = None
_lock = asyncio.Lock()


# ------------------------------------------------------------------ serialization
def _default(v: Any) -> Any:
    if isinstance(v, datetime):
        return (v if v.tzinfo else v.replace(tzinfo=timezone.utc)).isoformat()
    return str(v)


def encode_event(ev: dict) -> tuple[str, bytes, bytes]:
    """→ (kafka topic, key, value). Pure function (unit-tested)."""
    topic = ev["topic"]
    record = {
        "event_id": ev["id"], "topic": topic, "type": ev["type"],
        "entity_id": ev.get("entity_id", ""), "payload": ev["payload"],
        "occurred_at": ev.get("occurred_at"), "seed": ev.get("seed", ""),
        "produced_at": datetime.now(timezone.utc),
    }
    key = str(ev.get("entity_id") or ev["id"]).encode()
    return kafka_topic_for(topic), key, json.dumps(record, default=_default).encode()


_DT_FIELDS = {"order_date", "ship_date", "paid_at", "signup_date", "detected_at", "resolved_at", "delivered_at"}


def _revive(obj: Any) -> Any:
    """Turn ISO strings of known timestamp fields back into datetimes (Bronze keeps types)."""
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if k in _DT_FIELDS and isinstance(v, str):
                try:
                    out[k] = datetime.fromisoformat(v.replace("Z", "+00:00"))
                    continue
                except ValueError:
                    pass
            out[k] = _revive(v)
        return out
    if isinstance(obj, list):
        return [_revive(x) for x in obj]
    return obj


def decode_record(value: bytes) -> dict:
    """Kafka record value → stream event (pure, unit-tested)."""
    rec = json.loads(value)
    occurred = rec.get("occurred_at")
    if isinstance(occurred, str):
        try:
            occurred = datetime.fromisoformat(occurred.replace("Z", "+00:00"))
        except ValueError:
            occurred = None
    rec["occurred_at"] = occurred
    rec["payload"] = _revive(rec.get("payload") or {})
    return rec


# ------------------------------------------------------------------ clients
def _pem_env(name: str) -> str:
    """PEM text from an env var (real newlines or literal \\n both work)."""
    return os.environ.get(name, "").strip().replace("\\n", "\n")


def _pem_file(text_var: str, path_var: str, filename: str) -> str:
    """Path to a PEM file: KAFKA_SSL_*FILE path, or the KAFKA_SSL_* text written to a private temp file."""
    path = os.environ.get(path_var, "").strip()
    if path:
        return path
    text = _pem_env(text_var)
    if not text:
        return ""
    import tempfile

    target = os.path.join(tempfile.gettempdir(), f"dataforge-kafka-{filename}")
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(text + "\n")
    return target


def _ssl_context() -> ssl.SSLContext:
    ca_text, ca_file = _pem_env("KAFKA_SSL_CA"), os.environ.get("KAFKA_SSL_CAFILE", "").strip()
    if ca_text:
        ctx = ssl.create_default_context(cadata=ca_text)
    elif ca_file:
        ctx = ssl.create_default_context(cafile=ca_file)
    else:
        ctx = ssl.create_default_context()  # public CA (Azure Event Hubs, Confluent Cloud…)
    cert = _pem_file("KAFKA_SSL_CERT", "KAFKA_SSL_CERTFILE", "service.cert")
    key = _pem_file("KAFKA_SSL_KEY", "KAFKA_SSL_KEYFILE", "service.key")
    if cert and key:  # mutual TLS (Aiven client-certificate auth)
        ctx.load_cert_chain(certfile=cert, keyfile=key)
    return ctx


def _client_kwargs() -> dict:
    s = get_settings()
    kw: dict[str, Any] = {"bootstrap_servers": s.kafka_bootstrap, "security_protocol": s.kafka_security_protocol}
    if s.kafka_security_protocol in ("SASL_SSL", "SSL"):
        kw["ssl_context"] = _ssl_context()
    if s.kafka_sasl_mechanism:
        kw.update(sasl_mechanism=s.kafka_sasl_mechanism, sasl_plain_username=s.kafka_sasl_username,
                  sasl_plain_password=s.kafka_sasl_password)
    return kw


def _topic_names() -> list[str]:
    return sorted({kafka_topic_for(t) for t in TOPICS})


async def _get_producer():
    global _producer
    if _producer is None:
        async with _lock:
            if _producer is None:
                from aiokafka import AIOKafkaProducer

                compression = os.environ.get("KAFKA_COMPRESSION", "gzip")
                p = AIOKafkaProducer(
                    **_client_kwargs(), acks="all",
                    enable_idempotence=os.environ.get("KAFKA_IDEMPOTENCE", "true").lower() == "true",
                    compression_type=None if compression in ("", "none") else compression,
                    linger_ms=20, max_batch_size=256 * 1024, request_timeout_ms=30000)
                await p.start()
                _producer = p
    return _producer


async def _get_consumer():
    global _consumer
    if _consumer is None:
        async with _lock:
            if _consumer is None:
                from aiokafka import AIOKafkaConsumer

                c = AIOKafkaConsumer(
                    *_topic_names(), **_client_kwargs(), group_id=get_settings().kafka_consumer_group,
                    enable_auto_commit=False, auto_offset_reset="earliest",
                    max_poll_records=5000, fetch_max_bytes=32 * 1024 * 1024)
                await c.start()
                _consumer = c
    return _consumer


async def start() -> None:
    await ensure_topics()
    try:
        await _get_producer()
        await _get_consumer()
        logger.info("kafka stream backend connected to %s", get_settings().kafka_bootstrap)
    except Exception:
        logger.exception("kafka connect failed (loops will retry)")


async def stop() -> None:
    global _producer, _consumer
    for client in (_consumer, _producer):
        if client is not None:
            try:
                await client.stop()
            except Exception:
                logger.exception("kafka client stop failed")
    _producer = _consumer = None


async def ensure_topics() -> None:
    """Create topics if the cluster allows it (Event Hubs: created by Terraform instead)."""
    try:
        from aiokafka.admin import AIOKafkaAdminClient, NewTopic
        from aiokafka.errors import TopicAlreadyExistsError

        admin = AIOKafkaAdminClient(**_client_kwargs())
        await admin.start()
        try:
            existing = set(await admin.list_topics())
            partitions = int(os.environ.get("KAFKA_TOPIC_PARTITIONS", "3"))
            replication = int(os.environ.get("KAFKA_REPLICATION_FACTOR", "1"))
            missing = [NewTopic(name=t, num_partitions=partitions, replication_factor=replication)
                       for t in _topic_names() if t not in existing]
            if missing:
                try:
                    await admin.create_topics(missing)
                    logger.info("created kafka topics: %s", [t.name for t in missing])
                except TopicAlreadyExistsError:
                    pass
        finally:
            await admin.close()
    except Exception as exc:
        logger.warning("kafka topic check skipped: %s", str(exc)[:200])


# ------------------------------------------------------------------ produce / consume
async def publish_events(events: list[dict]) -> int:
    if not events:
        return 0
    producer = await _get_producer()
    futures = []
    per_topic: dict[str, int] = {}
    for ev in events:
        topic, key, value = encode_event(ev)
        futures.append(await producer.send(topic, value=value, key=key))
        per_topic[ev["topic"]] = per_topic.get(ev["topic"], 0) + 1
    await asyncio.gather(*futures)  # wait for broker acks (acks=all) before counting them
    now = datetime.now(timezone.utc)
    recent = [{"event_id": e["id"], "topic": e["topic"], "type": e["type"], "entity_id": e.get("entity_id", ""),
               "occurred_at": e.get("occurred_at"), "produced_at": now} for e in events[-12:]]
    await db.stream_status.update_one(
        {"_id": "stream"},
        {"$inc": {"events_total": len(events), **{f"topic_counts.{k}": v for k, v in per_topic.items()}},
         "$set": {"updated_at": now, "backend": "kafka"},
         "$push": {"recent": {"$each": recent, "$slice": -12}}},
        upsert=True)
    return len(events)


async def drain(limit: int = 2000) -> int:
    """Poll one batch, land it in Bronze, THEN commit offsets."""
    from engine import stream

    consumer = await _get_consumer()
    batches = await consumer.getmany(timeout_ms=500, max_records=limit)
    records = [r for recs in batches.values() for r in recs]
    lag = await _lag(consumer)
    if not records:
        await db.stream_status.update_one(
            {"_id": "stream"}, {"$set": {"consumer_lag": lag, "checked_at": datetime.now(timezone.utc)}}, upsert=True)
        return 0
    now = datetime.now(timezone.utc)
    docs = []
    for r in records:
        try:
            docs.append(stream.bronze_doc(decode_record(r.value), True, now))
        except (ValueError, KeyError) as exc:  # poison message: quarantine instead of blocking the partition
            await db.quarantine.insert_one({"id": f"kafka:{r.topic}:{r.partition}:{r.offset}", "layer": "bronze",
                                            "topic": r.topic, "reason": f"undecodable_record: {exc}"[:200],
                                            "entity_id": "", "payload_snippet": {}, "run_id": None, "at": now})
    await stream.land_bronze(docs)
    await consumer.commit()
    offsets = {f"{tp.topic}:{tp.partition}": recs[-1].offset for tp, recs in batches.items() if recs}
    await db.stream_status.update_one(
        {"_id": "stream"},
        {"$inc": {"events_consumed": len(records)},
         "$set": {"consumer_lag": await _lag(consumer), "last_consumed_at": now, "offsets": offsets}},
        upsert=True)
    return len(records)


async def _lag(consumer) -> int:
    total = 0
    for tp in consumer.assignment():
        hw = consumer.highwater(tp)
        if hw is None:
            continue
        try:
            pos = await consumer.position(tp)
        except Exception:
            continue
        total += max(0, hw - pos)
    return total


async def stream_overview() -> dict:
    s = get_settings()
    status = await db.stream_status.find_one({"_id": "stream"}) or {}
    counts = status.get("topic_counts") or {}
    return {
        "backend": "kafka",
        "bootstrap": s.kafka_bootstrap,
        "consumer_group": s.kafka_consumer_group,
        "events_total": status.get("events_total", 0),
        "events_consumed": status.get("events_consumed", 0),
        "consumer_lag": status.get("consumer_lag", 0),
        "last_consumed_at": status.get("last_consumed_at"),
        "updated_at": status.get("updated_at"),
        "offsets": status.get("offsets", {}),
        "stream_retained": status.get("events_total", 0),  # retention is broker-side
        "topics": [{"_id": k, "count": v} for k, v in sorted(counts.items(), key=lambda kv: -kv[1])],
        "recent": list(reversed(status.get("recent") or [])),
        "connected": _producer is not None and _consumer is not None,
    }
