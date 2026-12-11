"""Recovery API: repair + reprocess quarantined data, verify, inspect dead letters."""

from __future__ import annotations

import json

from fastapi import APIRouter

from engine import recovery

router = APIRouter(prefix="/recovery", tags=["recovery"])


def _safe(v):
    return json.loads(json.dumps(v, default=str))


@router.post("/run")
async def run():
    """Run the recovery playbook now (operators; the DataOps Recovery Agent proposes it for approval)."""
    return _safe(await recovery.run_playbook(trigger="api"))


@router.get("/runs")
async def runs(limit: int = 20):
    return _safe(await recovery.list_runs(min(50, limit)))


@router.get("/dead-letters")
async def dead_letters(limit: int = 100):
    return _safe(await recovery.dead_letters(min(500, limit)))


@router.get("/integrity")
async def integrity():
    """Independent integrity scan of every Silver order."""
    return await recovery.integrity_scan()
