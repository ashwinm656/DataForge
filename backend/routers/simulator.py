"""What-If Scenario Simulator API."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException

from engine import simulator
from clerk_auth import require_user
from models.dataforge import SimRunRequest

router = APIRouter(prefix="/simulator", tags=["simulator"])


@router.post("/run")
async def run(req: SimRunRequest, user: dict = Depends(require_user)):
    try:
        return await simulator.run_simulation(req.params, req.horizon_days, req.name)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@router.get("/list")
async def list_sims(limit: int = 15):
    return await simulator.list_simulations(min(50, limit))
