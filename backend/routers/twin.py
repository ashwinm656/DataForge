"""Digital Twin API."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from lib.db import db
from engine import twin
from clerk_auth import require_user

router = APIRouter(prefix="/twin", tags=["twin"])


@router.get("/live")
async def live():
    return await twin.live()


@router.post("/tick")
async def tick(user: dict = Depends(require_user)):
    doc = await twin.tick()
    return {"ticked": doc is not None, "tick": doc.get("tick") if doc else None}


@router.get("/events")
async def events(limit: int = 40):
    rows = await db.twin_events.find({}).sort("at", -1).limit(min(100, limit)).to_list(100)
    return [{k: e.get(k) for k in ("id", "at", "kind", "title", "effect", "entity_refs", "severity", "tick")}
            for e in rows]
