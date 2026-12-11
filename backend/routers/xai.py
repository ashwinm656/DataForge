"""Explainable AI Investigation Engine API (incl. streaming AI narrative)."""

from __future__ import annotations

import json

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import StreamingResponse

from lib.db import db
from engine import detect, narrate
from clerk_auth import require_user
from models.dataforge import InvestigateRequest

router = APIRouter(prefix="/xai", tags=["xai"])

NARRATE_SYSTEM = (
    "You are the DATAFORGE Explainable AI investigator. You receive observed facts "
    "aggregated from an enterprise data platform and ranked hypotheses. Write a clear, "
    "structured diagnosis (max ~250 words) that (1) states the observed anomaly with numbers, "
    "(2) lists the most plausible causes strictly based on the provided evidence, "
    "(3) explicitly separates OBSERVED FACTS from HYPOTHESES, and (4) recommends the next "
    "data to pull. Never invent records, metrics or causes that are not in the evidence."
)


@router.get("/anomalies")
async def anomalies(status: str | None = None, limit: int = 50):
    rows = await detect.list_anomalies(status, min(100, limit))
    return [{k: a.get(k) for k in ("id", "metric", "date", "value", "expected_median", "score",
                                   "severity", "direction", "status", "detected_at", "window")}
            for a in rows]


@router.post("/scan")
async def scan(user: dict = Depends(require_user)):
    return await detect.scan_anomalies()


@router.post("/investigate")
async def investigate(req: InvestigateRequest, user: dict = Depends(require_user)):
    try:
        inv = await detect.investigate(req.anomaly_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    inv.pop("_id", None)
    return inv


@router.get("/investigations")
async def investigations(limit: int = 30):
    rows = await detect.list_investigations(min(60, limit))
    return [{k: i.get(k) for k in ("id", "anomaly_id", "metric", "date", "status", "top_hypothesis",
                                   "affected_record_count", "created_at", "ai_used")} for i in rows]


@router.get("/investigations/{inv_id}")
async def get_investigation(inv_id: str):
    inv = await detect.get_investigation(inv_id)
    if not inv:
        raise HTTPException(status_code=404, detail="investigation not found")
    inv.pop("_id", None)
    return inv


@router.post("/investigations/{inv_id}/narrate")
async def narrate_investigation(inv_id: str, user: dict = Depends(require_user)):
    inv = await detect.get_investigation(inv_id)
    if not inv:
        raise HTTPException(status_code=404, detail="investigation not found")

    evidence = {
        "metric": inv["metric"], "date": inv["date"],
        "affected_records": inv.get("affected_record_count"),
        "facts": inv.get("facts", []),
        "hypotheses": inv.get("hypotheses", []),
    }
    fallback = (
        f"OBSERVED FACTS: {inv['metric']} on {inv['date']} deviated strongly from its trailing-14d "
        f"median ({inv['facts'][0]['fact'] if inv['facts'] else 'n/a'}). "
        f"{inv.get('affected_record_count', 0)} orders fall inside the affected window. "
        f"HYPOTHESES (ranked): " + "; ".join(
            f"{h['hypothesis']} (confidence {h['confidence']}, basis: {h['basis']})"
            for h in inv.get("hypotheses", [])) +
        ". NEXT DATA: compare per-region order counts and quarantine volume for the same window."
    )

    async def gen():
        parts: list[str] = []
        try:
            async for chunk in narrate.stream_narrative(
                    NARRATE_SYSTEM,
                    json.dumps(evidence, default=str, ensure_ascii=False)[:14000],
                    fallback):
                parts.append(chunk)
                yield f"data: {json.dumps({'delta': chunk})}\n\n"
        except Exception:
            pass
        text = "".join(parts) or fallback
        await db.investigations.update_one(
            {"id": inv_id}, {"$set": {"ai_narrative": text, "ai_used": True}})
        yield f"data: {json.dumps({'done': True})}\n\n"

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
