"""Enterprise Knowledge Graph API."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from engine import knowledge
from clerk_auth import require_user

router = APIRouter(prefix="/graph", tags=["knowledge-graph"])


@router.get("/overview")
async def overview():
    return await knowledge.overview()


@router.get("/neighborhood/{node_id:path}")
async def neighborhood(node_id: str, depth: int = 1):
    return await knowledge.neighborhood(node_id, depth)


@router.get("/impact/{node_id:path}")
async def impact(node_id: str):
    return await knowledge.impact(node_id)


@router.post("/rebuild")
async def rebuild(user: dict = Depends(require_user)):
    return await knowledge.rebuild()
