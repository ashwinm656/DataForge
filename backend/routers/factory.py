"""Synthetic Data Factory API."""

from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException

from lib.db import db
from engine import factory
from engine.generator import SCENARIOS
from clerk_auth import require_user
from models.dataforge import ConfigUpdate, RunCreate, ContinuousToggle

router = APIRouter(prefix="/factory", tags=["factory"])


@router.get("/config")
async def get_config():
    return await factory.get_config()


@router.put("/config")
async def put_config(patch: ConfigUpdate, user: dict = Depends(require_user)):
    return await factory.update_config(patch.model_dump(exclude_none=True))


@router.get("/scenarios")
async def scenarios():
    return [{"key": s.key, "label": s.label, "description": s.description,
             "parameters": {k: v for k, v in s.__dict__.items() if k not in ("key", "label", "description")}}
            for s in SCENARIOS.values()]


@router.get("/runs")
async def list_runs(limit: int = 25):
    runs = await db.factory_runs.find({}).sort("created_at", -1).limit(min(100, limit)).to_list(100)
    return [{k: r.get(k) for k in ("id", "kind", "trigger", "config", "seed", "status", "progress",
                                   "stats", "error", "created_at", "started_at", "finished_at",
                                   "duration_ms", "ingestion_path")} for r in runs]


@router.get("/runs/{run_id}")
async def get_run(run_id: str):
    r = await db.factory_runs.find_one({"id": run_id})
    if not r:
        raise HTTPException(status_code=404, detail="run not found")
    r.pop("_id", None)
    return r


@router.post("/runs")
async def create_run(req: RunCreate, user: dict = Depends(require_user)):
    if req.kind not in ("on_demand", "historical"):
        raise HTTPException(status_code=422, detail="kind must be on_demand or historical")
    run = await factory.create_run(req.kind, req.overrides)
    import asyncio
    asyncio.create_task(factory.execute_run(run["id"]))
    return run


@router.post("/runs/{run_id}/cancel")
async def cancel_run(run_id: str, user: dict = Depends(require_user)):
    return await factory.cancel_run(run_id)


@router.post("/continuous")
async def toggle_continuous(req: ContinuousToggle, user: dict = Depends(require_user)):
    return await factory.set_continuous(req.enabled)


@router.get("/stats")
async def stats():
    now = datetime.now(timezone.utc)
    cfg = await factory.get_config()
    events_total = (await db.factory_runs.aggregate([
        {"$group": {"_id": None, "events": {"$sum": "$stats.events"}}}
    ]).to_list(1) or [{}])[0].get("events", 0)
    return {
        "runs_total": await db.factory_runs.count_documents({}),
        "runs_24h": await db.factory_runs.count_documents({"created_at": {"$gte": now.replace(hour=0, minute=0)}}),
        "records_generated": events_total,
        "continuous_enabled": bool((cfg.get("continuous") or {}).get("enabled")),
    }
