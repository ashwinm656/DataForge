"""AI Analyst API: tool-using agent grounded in platform data."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from engine import ai_agent

router = APIRouter(prefix="/ai", tags=["ai-analyst"])


class AskRequest(BaseModel):
    question: str = Field(..., min_length=3, max_length=2000)
    use_llm: bool = True


@router.post("/ask")
async def ask(req: AskRequest):
    try:
        return await ai_agent.ask(req.question, req.use_llm)
    except ValueError as exc:
        raise HTTPException(422, str(exc))


@router.get("/sessions")
async def sessions(limit: int = 20):
    return await ai_agent.history(min(50, limit))


@router.get("/tools")
async def tools():
    return ai_agent.tool_catalog()
