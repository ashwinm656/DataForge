"""Shared helpers for DATAFORGE DAGs.

The DAGs orchestrate the platform through its REST API (service-token auth), so the
heavy dependencies (Spark, MLflow, XGBoost…) stay in the backend image and Airflow's
own pinned dependency set is never mixed with FastAPI's.
"""

from __future__ import annotations

import os
from datetime import timedelta

import requests

API_URL = os.environ.get("DATAFORGE_API_URL", "http://backend:8001/api").rstrip("/")
TOKEN = os.environ.get("DATAFORGE_SERVICE_TOKEN", "")
QUALITY_GATE = float(os.environ.get("DATAFORGE_QUALITY_GATE", "0.95"))

DEFAULT_ARGS = {
    "owner": "dataforge",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=45),
}


class SkipStep(Exception):
    """Raised when an optional integration is not configured (HTTP 503)."""


def api(method: str, path: str, json: dict | None = None, timeout: int = 1800) -> dict | list:
    resp = requests.request(method, f"{API_URL}{path}", json=json, timeout=timeout,
                            headers={"Authorization": f"Bearer {TOKEN}"})
    if resp.status_code == 503:
        raise SkipStep(resp.text[:300])
    resp.raise_for_status()  # 4xx/5xx → task failure → Airflow retry policy
    return resp.json()


def check_quality(run: dict) -> dict:
    """Quality gate: fail the task (and therefore retry/alert) below the threshold."""
    score = (run.get("quality") or {}).get("overall_score")
    if run.get("status") == "failed":
        raise RuntimeError(f"pipeline run {run.get('id')} failed: {run.get('error')}")
    if score is not None and score < QUALITY_GATE:
        raise ValueError(f"quality gate breached: {score} < {QUALITY_GATE} (run {run.get('id')})")
    return {"run_id": run.get("id"), "status": run.get("status"), "quality": score}
