"""Medallion pipeline API: overview, runs, datasets, stream telemetry."""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends, HTTPException

from lib.db import db
from engine import medallion, stream
from clerk_auth import require_user
from models.dataforge import PipelineRunRequest

router = APIRouter(prefix="/pipelines", tags=["pipelines"])


@router.get("/overview")
async def overview():
    latest = await db.pipeline_runs.find({}).sort("started_at", -1).limit(10).to_list(10)
    layers = {}
    for layer, prefix in (("bronze", "bronze_events"), ("silver", "silver_orders"), ("gold", "gold_daily_metrics")):
        layers[layer] = await db[prefix].estimated_document_count()
    total_quarantined = await db.quarantine.count_documents({})
    return {
        "layer_rows": layers,
        "quarantined_total": total_quarantined,
        "latest_runs": [{k: r.get(k) for k in ("id", "trigger", "mode", "status", "started_at",
                                               "finished_at", "duration_ms", "layers", "quality", "error")}
                        for r in latest],
        "datasets": await medallion.catalog(),
    }


@router.get("/runs")
async def list_runs(limit: int = 20):
    runs = await db.pipeline_runs.find({}).sort("started_at", -1).limit(min(60, limit)).to_list(60)
    return [{k: r.get(k) for k in ("id", "trigger", "mode", "status", "started_at", "finished_at",
                                   "duration_ms", "layers", "quality", "error")} for r in runs]


@router.get("/runs/{run_id}")
async def get_run(run_id: str):
    r = await db.pipeline_runs.find_one({"id": run_id})
    if not r:
        raise HTTPException(status_code=404, detail="run not found")
    r.pop("_id", None)
    return r


@router.post("/run")
async def trigger_run(req: PipelineRunRequest, user: dict = Depends(require_user)):
    full = req.mode == "full"
    run = await medallion.run_pipeline(trigger="manual", full=full)
    return {k: run.get(k) for k in ("id", "trigger", "mode", "status", "started_at", "finished_at",
                                    "duration_ms", "layers", "quality", "error")}


@router.get("/datasets")
async def datasets():
    return await medallion.catalog()


@router.get("/stream")
async def stream_status():
    return await stream.stream_overview()


@router.get("/quarantine")
async def quarantine(limit: int = 50):
    rows = await db.quarantine.find({}).sort("at", -1).limit(min(200, limit)).to_list(200)
    return [{k: q.get(k) for k in ("id", "layer", "topic", "reason", "entity_id", "payload_snippet", "at", "run_id")}
            for q in rows]
