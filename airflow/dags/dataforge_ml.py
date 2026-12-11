"""Nightly ML: hypothesis battery, model comparison (MLflow), monitoring and drift-triggered retraining."""

from __future__ import annotations

from datetime import datetime

try:
    from airflow.sdk import dag, task
except ImportError:
    from airflow.decorators import dag, task

from dataforge_common import DEFAULT_ARGS, api

TASKS = ["cancellation", "order_value", "revenue_forecast"]
MONITORED = ["cancellation", "order_value"]


@dag(dag_id="dataforge_ml_nightly", schedule="30 2 * * *", start_date=datetime(2026, 1, 1), catchup=False,
     max_active_runs=1, default_args=DEFAULT_ARGS, tags=["dataforge", "ml", "mlflow"],
     doc_md="Monitor the MLflow champions; retrain (compare candidates, promote if better) only the tasks "
            "whose model or data drifted, plus a weekly full retrain on Sundays.")
def ml_nightly():
    @task
    def statistics() -> dict:
        res = api("POST", "/ds/tests")
        return {"significant": sum(1 for t in res["tests"] if t.get("significant")), "tests": len(res["tests"])}

    @task
    def monitor(task_name: str) -> dict:
        try:
            res = api("POST", "/mlops/monitor", {"task": task_name})
            return {"task": task_name, "status": res["status"]}
        except Exception as exc:  # no champion yet → train one
            return {"task": task_name, "status": "missing", "error": str(exc)[:200]}

    @task
    def choose(statuses: list[dict], logical_date=None) -> list[str]:
        weekly = logical_date is not None and logical_date.weekday() == 6
        drifted = [s["task"] for s in statuses if s["status"] in ("degraded", "missing")]
        return TASKS if weekly else (drifted + ["revenue_forecast"])  # forecast refits nightly (cheap, new days)

    @task
    def retrain(task_name: str) -> dict:
        res = api("POST", "/mlops/experiments", {"task": task_name, "promote": True})
        return {"task": task_name, "champion": res["champion"], "promoted": res["promoted"],
                "model": f"{res['mlflow'].get('model_name')} v{res['mlflow'].get('model_version')}"}

    statistics()
    statuses = monitor.expand(task_name=MONITORED)
    retrain.expand(task_name=choose(statuses))


ml_nightly()
