"""Settings, service-token auth and the Parquet lake."""

import os
from datetime import datetime, timezone

import pandas as pd
import pytest
from fastapi import HTTPException
from starlette.requests import Request

from lib.settings import get_settings, reset_settings


@pytest.fixture
def env(monkeypatch):
    yield monkeypatch
    reset_settings()


def test_settings_defaults_are_lite(env):
    env.delenv("DATAFORGE_STREAM_BACKEND", raising=False)
    env.delenv("DATAFORGE_PROCESSING_ENGINE", raising=False)
    reset_settings()
    s = get_settings()
    assert s.stream_backend == "mongo" and s.processing_engine == "pandas" and s.lake_enabled


def test_settings_reject_unknown_backend(env):
    env.setenv("DATAFORGE_STREAM_BACKEND", "rabbitmq")
    reset_settings()
    with pytest.raises(ValueError):
        get_settings()


def test_public_settings_mask_credentials(env):
    env.setenv("DATAFORGE_WAREHOUSE_URL", "postgresql+psycopg://user:s3cret@db:5432/dw")
    reset_settings()
    pub = get_settings().public()
    assert "s3cret" not in str(pub) and pub["warehouse"].endswith("@db:5432/dw")


def _request(token: str) -> Request:
    return Request({"type": "http", "headers": [(b"authorization", f"Bearer {token}".encode())]})


def test_service_token_authenticates_machine_callers():
    from clerk_auth import require_user

    user = require_user(_request(os.environ["DATAFORGE_SERVICE_TOKEN"]))
    assert user["user_id"] == "service:automation"


def test_wrong_or_short_service_token_rejected(env):
    from clerk_auth import require_user

    env.delenv("CLERK_SECRET_KEY", raising=False)
    with pytest.raises(HTTPException) as exc:
        require_user(_request("not-the-token"))
    assert exc.value.status_code == 503  # falls through to Clerk, which is not configured here
    env.setenv("DATAFORGE_SERVICE_TOKEN", "short")
    with pytest.raises(HTTPException):
        require_user(_request("short"))  # tokens under 24 chars are never accepted


def test_lake_roundtrip_handles_mongo_shaped_rows():
    from bson import ObjectId
    from engine import lake

    df = pd.DataFrame([
        {"id": "a", "when": datetime(2026, 1, 2, tzinfo=timezone.utc), "flags": ["x", "y"],
         "nested": {"k": 1}, "oid": ObjectId(), "ok": True, "amount": 1.5},
        {"id": "b", "when": datetime(2026, 1, 3, tzinfo=timezone.utc), "flags": [],
         "nested": {"k": 2}, "oid": ObjectId(), "ok": False, "amount": 2},
    ])
    res = lake.write_table("silver", "unit_roundtrip", df)
    assert res["rows"] == 2
    back = lake.read_table("silver", "unit_roundtrip").sort_values("id")
    assert list(back["id"]) == ["a", "b"]
    assert str(back["when"].dt.tz) == "UTC"
    assert back["nested"].iloc[0] == '{"k": 1}'
    assert list(back["flags"].iloc[0]) == ["x", "y"]
    assert back["amount"].tolist() == [1.5, 2.0]


def test_lake_append_partitions_and_catalog():
    from engine import lake

    docs = [{"event_id": f"e{i}", "topic": "orders" if i % 2 else "customers", "type": "t", "entity_id": str(i),
             "payload": {"id": str(i), "order_date": datetime(2026, 3, 1, tzinfo=timezone.utc)},
             "occurred_at": datetime(2026, 3, 1, tzinfo=timezone.utc)} for i in range(10)]
    lake.append_bronze(docs[:6], "batch-1")
    lake.append_bronze(docs[6:], "batch-2")
    assert {"batch-1", "batch-2"} <= set(lake.bronze_batches())
    events = lake.read_table("bronze", "events")
    assert set(events["topic"]) == {"orders", "customers"}
    assert '"order_date": "2026-03-01T00:00:00+00:00"' in events["payload"].iloc[0]
    catalog = {(t["layer"], t["table"]): t for t in lake.describe_tables()}
    assert catalog[("bronze", "events")]["rows"] >= 10
    assert any(c["name"] == "payload" for c in catalog[("bronze", "events")]["columns"])
