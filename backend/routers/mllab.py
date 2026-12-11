"""Self-Evolving ML Laboratory API."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException

from engine import ml
from clerk_auth import require_user
from models.dataforge import DriftRequest, TrainRequest

router = APIRouter(prefix="/ml", tags=["ml-lab"])


@router.get("/models")
async def models():
    rows = await ml.list_models()
    return [{k: m.get(k) for k in ("id", "name", "task", "algorithm", "version", "status",
                                   "metrics", "previous_metrics", "features", "predictions", "extra",
                                   "trained_on", "trained_at", "drift_latest")} for m in rows]


@router.post("/train")
async def train(req: TrainRequest, user: dict = Depends(require_user)):
    try:
        model = await ml.train_task(req.task)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"training failed: {str(exc)[:200]}")
    return {k: model.get(k) for k in ("id", "name", "task", "algorithm", "version", "status",
                                      "metrics", "features", "predictions", "extra", "trained_rows")}


@router.post("/drift")
async def drift(req: DriftRequest, user: dict = Depends(require_user)):
    try:
        return await ml.compute_drift(req.model_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@router.get("/drift")
async def drift_history(limit: int = 30):
    rows = await ml.list_drift(min(60, limit))
    return [{k: d.get(k) for k in ("id", "model_id", "at", "psi_by_feature", "overall_psi", "status")}
            for d in rows]
