"""Manually-triggered historical backfill: generate a reproducible scenario, wait, process, retrain."""

from __future__ import annotations

from datetime import datetime

try:
    from airflow.sdk import Param, dag, task
except ImportError:
    from airflow.decorators import dag, task
    from airflow.models.param import Param

from dataforge_common import DEFAULT_ARGS, api, check_quality


@dag(dag_id="dataforge_historical_backfill", schedule=None, start_date=datetime(2026, 1, 1), catchup=False,
     default_args=DEFAULT_ARGS, tags=["dataforge", "factory"],
     params={"scenario": Param("baseline", enum=["baseline", "demand_surge", "supply_disruption", "economic_downturn",
                                                 "high_growth", "quality_degradation"]),
             "seed": Param("42", type="string"),
             "num_orders": Param(50000, type="integer", minimum=10, maximum=3000000),
             "window_days": Param(545, type="integer", minimum=30, maximum=1460)})
def historical_backfill():
    @task
    def start_generation(params=None) -> str:
        run = api("POST", "/factory/runs", {"kind": "historical", "overrides": {
            "scenario": params["scenario"], "seed": params["seed"], "num_orders": params["num_orders"],
            "window_days": params["window_days"]}})
        return run["id"]

    @task.sensor(poke_interval=30, timeout=3 * 3600, mode="reschedule")
    def generation_done(run_id: str) -> bool:
        run = api("GET", f"/factory/runs/{run_id}")
        if run["status"] in ("failed", "cancelled"):
            raise RuntimeError(f"generation run {run_id} {run['status']}: {run.get('error')}")
        return run["status"] == "completed"

    @task
    def full_pipeline() -> dict:
        return check_quality(api("POST", "/pipelines/run", {"mode": "full"}))

    @task
    def retrain_all(_gate: dict) -> list[dict]:
        out = []
        for t in ("cancellation", "order_value", "revenue_forecast"):
            res = api("POST", "/mlops/experiments", {"task": t, "promote": True})
            out.append({"task": t, "champion": res["champion"], "promoted": res["promoted"]})
        return out

    run_id = start_generation()
    done = generation_done(run_id)
    gate = full_pipeline()
    done >> gate
    retrain_all(gate)


historical_backfill()
