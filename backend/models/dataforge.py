"""Request models for the DATAFORGE API (Pydantic v2). Response shapes mirror
the engine documents and are hand-mirrored as TS interfaces in
frontend/src/lib/types.ts — keep the pair in sync in the same edit."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class ConfigUpdate(BaseModel):
    scenario: str | None = None
    seed: str | None = None
    num_customers: int | None = None
    num_products: int | None = None
    num_suppliers: int | None = None
    num_orders: int | None = None
    window_days: int | None = None
    schedule: dict[str, Any] | None = None
    continuous: dict[str, Any] | None = None


class RunCreate(BaseModel):
    kind: str = Field(default="on_demand", description="on_demand | historical")
    overrides: dict[str, Any] = Field(default_factory=dict)


class ContinuousToggle(BaseModel):
    enabled: bool


class PipelineRunRequest(BaseModel):
    mode: str = Field(default="incremental", description="incremental | full")


class SimRunRequest(BaseModel):
    params: dict[str, float] = Field(default_factory=dict)
    horizon_days: int = 30
    name: str | None = None


class InvestigateRequest(BaseModel):
    anomaly_id: str


class TrainRequest(BaseModel):
    task: str


class DriftRequest(BaseModel):
    model_id: str


class AgentRunRequest(BaseModel):
    use_llm: bool = False


class ActionDecisionRequest(BaseModel):
    approved: bool
    note: str = ""


class FaultCreate(BaseModel):
    kind: str = Field(default="dirty_batch", description="dirty_batch | event_flood")
    target_layer: str = "stream"
    params: dict[str, Any] = Field(default_factory=dict)
