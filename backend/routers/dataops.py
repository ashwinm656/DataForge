"""Autonomous DataOps Agents API."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException

from lib.db import db
from engine import ops
from clerk_auth import require_user
from models.dataforge import AgentRunRequest, ActionDecisionRequest

router = APIRouter(prefix="/dataops", tags=["dataops"])


@router.get("/agents")
async def agents():
    return await ops.agents_status()


@router.post("/agents/{agent_id}/run")
async def run_agent(agent_id: str, req: AgentRunRequest, user: dict = Depends(require_user)):
    try:
        run = await ops.run_agent(agent_id, use_llm=req.use_llm)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    actions = await db.agent_actions.find({"run_id": run["id"]}).to_list(20)
    run["action_details"] = [{k: a.get(k) for k in ("id", "kind", "title", "detail", "impact",
                                                    "status", "params", "result")} for a in actions]
    return run


@router.get("/actions")
async def actions(status: str | None = None, limit: int = 40):
    rows = await ops.list_actions(status, min(100, limit))
    return [{k: a.get(k) for k in ("id", "agent_id", "run_id", "kind", "title", "detail", "impact",
                                   "status", "params", "proposed_at", "decided_at", "decided_by",
                                   "note", "result")} for a in rows]


@router.post("/actions/{action_id}/decide")
async def decide(action_id: str, req: ActionDecisionRequest, user: dict = Depends(require_user)):
    try:
        return await ops.execute_action(action_id, req.approved, user["user_id"], req.note)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@router.get("/runs")
async def runs(agent_id: str | None = None, limit: int = 30):
    rows = await ops.list_runs(agent_id, min(60, limit))
    return [{k: r.get(k) for k in ("id", "agent_id", "at", "findings", "actions", "summary",
                                   "llm_used", "duration_ms")} for r in rows]


@router.get("/audit")
async def audit(limit: int = 60):
    rows = await db.audit_log.find({}).sort("at", -1).limit(min(200, limit)).to_list(200)
    return [{k: a.get(k) for k in ("id", "at", "actor", "action", "target", "detail")} for a in rows]
