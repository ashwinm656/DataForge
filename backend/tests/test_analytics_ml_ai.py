"""Data science, feature store, MLOps (MLflow) and the AI analyst on a seeded platform.
One module ⇒ one seeded dataset (module-scoped fixture)."""

import json
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

pytestmark = pytest.mark.usefixtures("seeded_platform")


# ------------------------------------------------------------------ features
def test_order_features_are_point_in_time_correct():
    from engine.features import build_order_features

    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    orders = pd.DataFrame({
        "id": ["o1", "o2", "o3", "o4"], "customer_id": ["c", "c", "c", "d"],
        "order_date": [t0, t0 + timedelta(days=2), t0 + timedelta(days=5), t0 + timedelta(days=1)],
        "status": ["cancelled", "delivered", "delivered", "delivered"], "channel": "web", "region": "EMEA",
        "segment": "SMB", "item_count": 1, "units": 1, "discount_rate": 0.0,
        "total_amount": [100.0, 50.0, 70.0, 10.0], "basket_categories": 1, "max_unit_price": 1.0,
        "avg_unit_price": 1.0, "signup_date": t0 - timedelta(days=10)})
    f = build_order_features(orders).set_index("id")
    assert f.loc["o1", "cust_prior_orders"] == 0 and f.loc["o1", "is_first_order"] == 1
    assert f.loc["o2", "cust_prior_cancel_rate"] == 1.0           # only o1 (cancelled) is in o2's past
    assert f.loc["o3", "cust_prior_cancel_rate"] == 0.5           # o1, o2 — never its own label
    assert f.loc["o3", "cust_prior_avg_value"] == 75.0
    assert f.loc["o3", "cust_days_since_prev"] == 3.0
    assert f.loc["o2", "cust_tenure_days"] == 12.0


async def test_feature_store_build_writes_lake_and_metadata():
    from engine import features, lake

    res = await features.build_all()
    names = {f["name"]: f for f in res["feature_sets"]}
    assert names["order_features"]["rows"] > 1000 and names["customer_features"]["rows"] > 100
    assert lake.table_exists("features", "order_features")
    assert len(await features.list_feature_sets()) == 3


# ------------------------------------------------------------------ statistics
async def test_eda_profiles_real_columns():
    from engine import datascience

    out = await datascience.eda()
    cols = {p["column"]: p for p in out["profile"]}
    assert cols["total_amount"]["n"] > 1000 and cols["total_amount"]["median"] > 0
    assert cols["channel"]["distinct"] >= 3
    assert len(out["correlation"]["matrix"]) == len(out["correlation"]["columns"])
    assert sum(b["count"] for b in out["histograms"]["order_value_log"]) > 1000


async def test_hypothesis_battery_is_fdr_corrected():
    from engine import datascience

    res = await datascience.hypothesis_tests()
    ids = {t["id"] for t in res["tests"]}
    assert {"chi2_cancel_channel", "kruskal_value_region", "welch_weekend_revenue", "ols_value_drivers", "adf_revenue"} <= ids
    for t in res["tests"]:
        if t.get("p_value") is not None:
            assert t["p_adjusted"] >= t["p_value"] - 1e-12
            assert isinstance(t["significant"], bool)


def test_ab_analysis_detects_a_real_effect_and_flags_srm():
    from engine.datascience import analyze_ab

    rng = np.random.default_rng(1)
    a = pd.DataFrame({"variant": "A", "status": np.where(rng.random(4000) < 0.10, "cancelled", "delivered")})
    b = pd.DataFrame({"variant": "B", "status": np.where(rng.random(4000) < 0.06, "cancelled", "delivered")})
    res = analyze_ab(pd.concat([a, b]), "conversion", expected_share_b=0.5)
    assert res["significant"] and res["difference"] > 0 and res["difference_ci"][0] > 0
    assert not res["srm"]["mismatch"]
    skewed = analyze_ab(pd.concat([a, b.head(3000)]), "conversion", expected_share_b=0.5)
    assert skewed["srm"]["mismatch"] and skewed["verdict"].startswith("Invalid")


async def test_hash_ab_is_analysed_per_customer_and_aa_mostly_null():
    from engine import datascience

    sig = 0
    for k in range(10):
        r = await datascience.ab_test(metric="conversion", split="hash", experiment=f"aa-{k}")
        assert "per customer" in r["design"] and r["n"]["A"] + r["n"]["B"] <= 260
        sig += r["significant"]
    assert sig <= 3  # A/A: false-positive rate ≈ alpha


async def test_observational_ab_requires_two_groups():
    from engine import datascience

    with pytest.raises(ValueError):
        await datascience.ab_test(metric="order_value", split="channel", group_a="web")


# ------------------------------------------------------------------ MLOps
async def test_experiment_compares_candidates_logs_mlflow_and_promotes():
    from engine import mlops
    from lib.db import db

    res = await mlops.run_experiment("order_value")
    names = {c["name"] for c in res["leaderboard"]}
    assert {"baseline_numpy_ols", "ridge", "random_forest", "hist_gradient_boosting", "xgboost"} == names
    assert all(c["mlflow_run_id"] for c in res["leaderboard"])
    assert res["mlflow"]["model_version"] and res["mlflow"]["model_uri"].endswith("@champion")
    if res["promoted"]:
        model = await db.ml_models.find_one({"id": res["promoted_model_id"]})
        assert model["status"] == "healthy" and model["extra"]["mlflow"]["model_name"] == "dataforge-order_value"
        assert model["training_profile"]  # existing PSI drift keeps working on promoted models
    reg = await mlops.registry()
    entry = next(m for m in reg["models"] if m["task"] == "order_value")
    assert entry["champion_version"] == int(res["mlflow"]["model_version"]) or str(entry["champion_version"]) == res["mlflow"]["model_version"]


async def test_cancellation_experiment_and_monitoring():
    from engine import mlops

    res = await mlops.run_experiment("cancellation", promote=True)
    m = next(c for c in res["leaderboard"] if c["name"] == res["champion"])["metrics"]
    assert 0.0 <= m["roc_auc"] <= 1.0 and m["cv_roc_auc_mean"] is not None
    assert res["feature_importance"]
    # monitoring needs a promoted MLflow champion; force promotion if the baseline won
    if not res["promoted"]:
        await mlops._promote("cancellation", {**res, "champion": {"name": res["champion"], "metrics": m,
                                                                  "test_scores": np.zeros(5)}, "train": None})
    mon = await mlops.monitor("cancellation")
    assert mon["status"] in ("healthy", "watch", "degraded")
    assert any(d["time_trending"] for d in mon["data_drift"])  # reported, not alarmed on


async def test_forecast_experiment_backtests_all_methods():
    from engine import mlops

    res = await mlops.run_experiment("revenue_forecast")
    assert {c["name"] for c in res["leaderboard"]} >= {"baseline_holt_ets", "seasonal_naive", "holt_winters", "sarimax"}
    assert len(res["forecast"]) == 14 and all(r["lower"] <= r["revenue"] <= r["upper"] for r in res["forecast"])


# ------------------------------------------------------------------ AI analyst
async def test_deterministic_analyst_is_grounded_and_cites_tools():
    from engine import ai_agent, detect

    await detect.scan_anomalies()
    res = await ai_agent.ask("Why did revenue move, and how is pipeline quality?", use_llm=False)
    tools = [s["tool"] for s in res["steps"]]
    assert res["mode"] == "deterministic"
    assert "list_anomalies" in tools and "pipeline_health" in tools and "get_kpis" in tools
    assert res["citations"] and not res["invalid_citations"]
    assert res["grounding"]["ungrounded_numbers"] == []


async def test_llm_loop_uses_tools_and_flags_invented_numbers(monkeypatch):
    from engine import ai_agent, narrate

    replies = iter([
        json.dumps({"thought": "need KPIs", "tool": "get_kpis", "args": {"days": 7}}),
        json.dumps({"thought": "breakdown", "tool": "segment_breakdown", "args": {"dimension": "channel", "days": 30}}),
        None,  # placeholder: final answer built from the real observation below
    ])
    seen: dict = {}

    async def fake_complete(system, prompt, max_tokens=1500):
        nxt = next(replies)
        if nxt is not None:
            return nxt
        obs = json.loads(prompt.split("Observation [T1]: ", 1)[1].split("\n", 1)[0])
        seen["revenue"] = obs["current"]["revenue"]
        return json.dumps({"final": f"Revenue was {obs['current']['revenue']} [T1]; churn hit 987654.3 [T2]."})

    monkeypatch.setattr(narrate, "complete", fake_complete)
    monkeypatch.setattr(narrate, "llm_available", lambda: True)
    res = await ai_agent.ask("How did revenue do this week?")
    assert res["mode"] == "llm" and [s["tool"] for s in res["steps"]] == ["get_kpis", "segment_breakdown"]
    assert res["citations"] == ["T1", "T2"]
    assert "987654.3" in res["grounding"]["ungrounded_numbers"]
    assert str(seen["revenue"]) not in res["grounding"]["ungrounded_numbers"]


# ------------------------------------------------------------------ API surface (in-process)
async def test_api_endpoints(app_client):
    assert (await app_client.get("/health")).json() == {"status": "ok"}
    stack = (await app_client.get("/platform/stack")).json()
    assert stack["components"]["mongodb"]["ok"] and stack["settings"]["stream_backend"] == "mongo"
    assert stack["components"]["lake"]["tables"] >= 5
    tables = (await app_client.get("/lake/tables")).json()
    assert any(t["layer"] == "gold" and t["table"] == "daily_metrics" for t in tables)
    prev = await app_client.get("/lake/preview/gold/daily_metrics?limit=3")
    assert prev.status_code == 200 and len(prev.json()["rows"]) == 3
    assert (await app_client.post("/ds/ab", json={"metric": "nope"})).status_code == 422
    r = await app_client.post("/ai/ask", json={"question": "give me a KPI summary", "use_llm": False})
    assert r.status_code == 200 and r.json()["steps"]
    assert (await app_client.get("/warehouse/reports")).status_code == 200
    assert (await app_client.post("/mlops/experiments", json={"task": "bogus"})).status_code == 422


async def test_api_requires_auth():
    import httpx
    from server import app

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test/api") as c:
        assert (await c.get("/platform/stack")).status_code in (401, 503)
        assert (await c.get("/health")).status_code == 200
