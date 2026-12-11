"""Hourly medallion pipeline with a quality gate, feature refresh and warehouse load."""

from __future__ import annotations

from datetime import datetime

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException

from dataforge_common import DEFAULT_ARGS, SkipStep, api, check_quality


@dag(dag_id="dataforge_medallion_hourly", schedule="@hourly", start_date=datetime(2026, 1, 1), catchup=False,
     max_active_runs=1, default_args=DEFAULT_ARGS, tags=["dataforge", "pipelines"],
     doc_md="Bronze → Silver → Gold (pandas or Spark engine, as configured in the backend), then quality "
            "gate, feature-store refresh and Postgres warehouse load.")
def medallion_hourly():
    @task
    def run_pipeline() -> dict:
        return api("POST", "/pipelines/run", {"mode": "incremental"})

    @task
    def quality_gate(run: dict) -> dict:
        return check_quality(run)

    @task
    def refresh_features(_gate: dict) -> dict:
        return api("POST", "/features/build")

    @task
    def load_warehouse(_gate: dict) -> dict:
        try:
            return api("POST", "/warehouse/load")
        except SkipStep as exc:
            raise AirflowSkipException(f"warehouse not configured: {exc}")

    gate = quality_gate(run_pipeline())
    refresh_features(gate)
    load_warehouse(gate)


medallion_hourly()
