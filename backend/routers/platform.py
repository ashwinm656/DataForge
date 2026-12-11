"""Platform API: technology-stack health, the Parquet lake, and the Postgres warehouse."""

from __future__ import annotations

import asyncio
import json
import os

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from lib.db import db
from lib.settings import get_settings
from engine import features, lake, narrate, stream, warehouse

router = APIRouter(tags=["platform"])


class SqlRequest(BaseModel):
    sql: str = Field(..., max_length=8000)
    limit: int = Field(default=200, ge=1, le=1000)


async def _check(coro, timeout: float = 4.0) -> dict:
    try:
        return await asyncio.wait_for(coro, timeout)
    except Exception as exc:  # health checks report, never raise
        return {"ok": False, "error": str(exc)[:200]}


async def _mongo() -> dict:
    await db.command("ping")
    return {"ok": True, "collections": len(await db.list_collection_names())}


async def _stream() -> dict:
    ov = await stream.stream_overview()
    ok = ov.get("connected", True) if ov.get("backend") == "kafka" else True
    return {"ok": ok, "backend": ov.get("backend"), "consumer_lag": ov.get("consumer_lag", 0),
            "events_total": ov.get("events_total", 0)}


async def _spark() -> dict:
    if get_settings().processing_engine != "spark":
        return {"ok": True, "selected": False, "note": "pandas engine selected"}
    from engine import spark_engine

    return {"ok": True, "selected": True, **await spark_engine.spark_status()}


async def _lake() -> dict:
    if not get_settings().lake_enabled:
        return {"ok": True, "enabled": False}
    tables = await asyncio.to_thread(lake.describe_tables)
    return {"ok": True, "enabled": True, "tables": len(tables), "rows": sum(t["rows"] for t in tables),
            "bytes": sum(t["bytes"] for t in tables)}


async def _warehouse() -> dict:
    st = await warehouse.status()
    return {"ok": (not st["enabled"]) or st.get("reachable", False), **st}


async def _mlflow() -> dict:
    from engine import mlops

    reg = await mlops.registry()
    return {"ok": True, "tracking_uri": reg["tracking_uri"], "registered_models": len(reg["models"]),
            "ui_url": reg.get("ui_url")}


@router.get("/platform/stack")
async def stack():
    """Which technologies are active and whether each is reachable."""
    checks = await asyncio.gather(_check(_mongo()), _check(_stream()), _check(_spark(), 10), _check(_lake(), 15),
                                  _check(_warehouse(), 8), _check(_mlflow(), 15))
    names = ("mongodb", "stream", "spark", "lake", "warehouse", "mlflow")
    return {"settings": get_settings().public(), "components": dict(zip(names, checks)),
            "llm": {"available": narrate.llm_available(), "provider": narrate.MODEL_PROVIDER, "model": narrate.MODEL_NAME},
            "airflow_ui_url": os.environ.get("AIRFLOW_UI_URL")}


@router.get("/lake/tables")
async def lake_tables():
    return await asyncio.to_thread(lake.describe_tables)


@router.get("/lake/preview/{layer}/{table}")
async def lake_preview(layer: str, table: str, limit: int = 25):
    if layer not in lake.LAYERS:
        raise HTTPException(404, "unknown layer")
    if not await asyncio.to_thread(lake.table_exists, layer, table):
        raise HTTPException(404, "table not found")
    df = await asyncio.to_thread(lake.read_table, layer, table)
    head = df.head(min(100, max(1, limit)))
    rows = json.loads(head.to_json(orient="records", date_format="iso", default_handler=str))  # NaN → null
    return {"columns": list(head.columns), "rows": rows, "total_rows": int(len(df))}


@router.get("/features")
async def feature_sets():
    return await features.list_feature_sets()


@router.post("/features/build")
async def build_features():
    try:
        return await features.build_all()
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@router.get("/warehouse/status")
async def warehouse_status():
    return await warehouse.status()


@router.post("/warehouse/load")
async def warehouse_load():
    if not warehouse.enabled():
        raise HTTPException(503, "warehouse not configured (set DATAFORGE_WAREHOUSE_URL)")
    try:
        return await warehouse.load_from_lake(db, trigger="api")
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@router.get("/warehouse/reports")
async def warehouse_reports():
    return [{"name": k, "title": v["title"], "sql": v["sql"].strip()} for k, v in warehouse.REPORTS.items()]


@router.get("/warehouse/reports/{name}")
async def warehouse_report(name: str):
    if not warehouse.enabled():
        raise HTTPException(503, "warehouse not configured (set DATAFORGE_WAREHOUSE_URL)")
    try:
        return await warehouse.run_report(name)
    except KeyError:
        raise HTTPException(404, "unknown report")


@router.post("/warehouse/query")
async def warehouse_query(req: SqlRequest):
    if not warehouse.enabled():
        raise HTTPException(503, "warehouse not configured (set DATAFORGE_WAREHOUSE_URL)")
    try:
        return await warehouse.run_sql(req.sql, req.limit)
    except ValueError as exc:
        raise HTTPException(422, str(exc))
    except Exception as exc:  # SQL errors from Postgres are user errors here
        raise HTTPException(400, f"query failed: {str(exc)[:300]}")
