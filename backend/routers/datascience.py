"""Data Science Studio API: EDA, hypothesis tests, A/B testing."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from engine import datascience

router = APIRouter(prefix="/ds", tags=["data-science"])


class AbRequest(BaseModel):
    metric: str = "conversion"
    split: str = "hash"
    group_a: str | None = None
    group_b: str | None = None
    experiment: str = Field(default="default", max_length=80)
    treatment_share: float = Field(default=0.5, gt=0.05, lt=0.95)
    alpha: float = Field(default=0.05, gt=0.001, lt=0.2)
    mde: float | None = Field(default=None, gt=0)
    since_days: int | None = Field(default=None, ge=1, le=2000)


@router.get("/eda")
async def eda():
    try:
        return await datascience.eda()
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@router.post("/tests")
async def run_tests():
    try:
        return await datascience.hypothesis_tests()
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@router.get("/tests/latest")
async def latest_tests():
    return await datascience.latest_tests() or {}


@router.post("/ab")
async def ab(req: AbRequest):
    try:
        return await datascience.ab_test(**req.model_dump())
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@router.get("/ab")
async def ab_history(limit: int = 20):
    return await datascience.list_ab_tests(min(50, limit))
