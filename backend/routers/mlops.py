"""MLOps API: model comparison experiments, MLflow registry, performance monitoring."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from engine import mlops

router = APIRouter(prefix="/mlops", tags=["mlops"])


class ExperimentRequest(BaseModel):
    task: str
    promote: bool = True


class MonitorRequest(BaseModel):
    task: str


@router.post("/experiments")
async def run_experiment(req: ExperimentRequest):
    try:
        return mlops.json_safe(await mlops.run_experiment(req.task, req.promote, trigger="api"))
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@router.get("/experiments")
async def experiments(task: str | None = None, limit: int = 20):
    return mlops.json_safe(await mlops.list_experiments(task, min(50, limit)))


@router.get("/registry")
async def registry():
    return await mlops.registry()


@router.post("/monitor")
async def monitor(req: MonitorRequest):
    try:
        return mlops.json_safe(await mlops.monitor(req.task))
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@router.get("/monitor")
async def monitor_history(limit: int = 20):
    return mlops.json_safe(await mlops.list_performance(min(50, limit)))
