"""Kafka backend: serialization, commit-after-landing, poison messages, lag — with an
in-process fake consumer — plus an opt-in round trip against a real broker."""

import json
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

import pytest

from lib.settings import reset_settings


@pytest.fixture
def kafka_mode(monkeypatch):
    monkeypatch.setenv("DATAFORGE_STREAM_BACKEND", "kafka")
    reset_settings()
    yield
    monkeypatch.delenv("DATAFORGE_STREAM_BACKEND")
    reset_settings()


def _event(i: int, topic: str = "orders") -> dict:
    return {"id": f"ev-{i}", "topic": topic, "type": "order_created", "entity_id": f"o-{i}",
            "payload": {"id": f"o-{i}", "order_date": datetime(2026, 5, 1, 9, tzinfo=timezone.utc), "total_amount": 10.5,
                        "items": [{"id": f"i-{i}", "quantity": 2}]},
            "occurred_at": datetime(2026, 5, 1, 9, tzinfo=timezone.utc), "seed": "t"}


def test_encode_decode_roundtrip_restores_timestamps(kafka_mode):
    from engine import kafka_stream

    topic, key, value = kafka_stream.encode_event(_event(1))
    assert topic == "dataforge.orders" and key == b"o-1"
    rec = kafka_stream.decode_record(value)
    assert rec["event_id"] == "ev-1"
    assert rec["payload"]["order_date"] == datetime(2026, 5, 1, 9, tzinfo=timezone.utc)
    assert rec["occurred_at"].tzinfo is not None
    assert rec["payload"]["items"][0]["quantity"] == 2


@dataclass(frozen=True)
class TP:
    topic: str
    partition: int


@dataclass
class Rec:
    topic: str
    partition: int
    offset: int
    value: bytes


class FakeConsumer:
    def __init__(self, records, fail_landing=False):
        self.records = records
        self.committed = False
        self.tp = TP("dataforge.orders", 0)

    async def getmany(self, timeout_ms, max_records):
        out, self.records = self.records[:max_records], self.records[max_records:]
        return {self.tp: out} if out else {}

    async def commit(self):
        self.committed = True

    def assignment(self):
        return {self.tp}

    def highwater(self, tp):
        return 10

    async def position(self, tp):
        return 7


async def test_drain_lands_bronze_then_commits_and_quarantines_poison(kafka_mode, monkeypatch):
    from tests.conftest import reset_db
    from engine import kafka_stream
    from lib.db import db

    await reset_db()
    await db.bronze_events.create_index("event_id", unique=True)
    good = [Rec("dataforge.orders", 0, i, kafka_stream.encode_event(_event(i))[2]) for i in range(5)]
    poison = Rec("dataforge.orders", 0, 5, b"{not json")
    fake = FakeConsumer(good + [poison])

    async def get_consumer():
        return fake

    monkeypatch.setattr(kafka_stream, "_get_consumer", get_consumer)
    moved = await kafka_stream.drain(100)
    assert moved == 6 and fake.committed
    assert await db.bronze_events.count_documents({}) == 5
    assert await db.quarantine.count_documents({"reason": {"$regex": "^undecodable_record"}}) == 1
    status = await db.stream_status.find_one({"_id": "stream"})
    assert status["consumer_lag"] == 3 and status["offsets"]["dataforge.orders:0"] == 5

    # replay of the same records (crash before commit) is idempotent in Bronze
    fake.records = good
    await kafka_stream.drain(100)
    assert await db.bronze_events.count_documents({}) == 5


@pytest.mark.kafka
async def test_real_broker_roundtrip(monkeypatch):
    """Produce → consume → Bronze against a real Kafka (CI service container)."""
    from tests.conftest import reset_db
    from engine import kafka_stream, stream
    from lib.db import db

    monkeypatch.setenv("DATAFORGE_STREAM_BACKEND", "kafka")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", os.environ["DATAFORGE_TEST_KAFKA_BOOTSTRAP"])
    monkeypatch.setenv("KAFKA_TOPIC_PREFIX", f"pytest{uuid.uuid4().hex[:6]}.")
    monkeypatch.setenv("KAFKA_CONSUMER_GROUP", f"pytest-{uuid.uuid4().hex[:6]}")
    reset_settings()
    await reset_db()
    await db.bronze_events.create_index("event_id", unique=True)
    try:
        await stream.ensure_capped()
        await stream.start()
        assert await stream.publish_events([_event(i) for i in range(50)]) == 50
        landed = 0
        for _ in range(40):
            landed += await stream.drain(1000)
            if landed >= 50:
                break
        assert await db.bronze_events.count_documents({}) == 50
        overview = await stream.stream_overview()
        assert overview["backend"] == "kafka" and overview["events_total"] == 50
    finally:
        await kafka_stream.stop()
        reset_settings()


@pytest.mark.spark
def test_bronze_stream_transform_parses_kafka_values():
    from engine import kafka_stream
    from spark_jobs.bronze_stream import to_bronze
    from spark_jobs.session import get_spark

    spark = get_spark()
    rows = [(None, kafka_stream.encode_event(_event(i))[2], "dataforge.orders", 0, i,
             datetime(2026, 5, 1, tzinfo=timezone.utc)) for i in range(3)]
    rows.append((None, b"garbage", "dataforge.orders", 0, 3, datetime(2026, 5, 1, tzinfo=timezone.utc)))
    df = spark.createDataFrame(rows, "key binary, value binary, topic string, partition int, offset long, timestamp timestamp")
    out = to_bronze(df).collect()
    assert len(out) == 3  # undecodable record dropped at the stream edge
    assert out[0]["topic"] == "orders" and out[0]["via_stream"]
    assert json.loads(out[0]["payload"])["total_amount"] == 10.5
