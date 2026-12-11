"""Explainable AI Investigation Engine.

Anomaly detection over real Gold metrics (robust z-score with median/MAD) and a
structured investigation builder that separates:

- OBSERVED FACTS — values aggregated directly from platform collections,
  each with the source collection it came from,
- HYPOTHESES — rule-ranked potential causes with confidence and the evidence
  they rest on, clearly labelled as inference.

The LLM narrative is generated on demand from the facts only, so the model
cannot invent evidence; a deterministic template is the fallback.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone

import numpy as np

from lib.db import db
from lib.dates import today_iso

logger = logging.getLogger(__name__)

METRICS = ["revenue", "orders_total", "aov", "cancellation_rate", "on_time_rate"]
ALIASES = {"orders_total": "orders"}


async def scan_anomalies() -> dict:
    """Robust z-scan of the last 60 completed days of gold daily metrics."""
    days = await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}).sort("date", -1).limit(60).to_list(60)
    days = list(reversed(days))
    if len(days) < 15:
        return {"new_anomalies": 0, "reason": "insufficient history"}
    new = 0
    for metric in METRICS:
        vals = np.array([float(d.get(metric)) if d.get(metric) is not None else np.nan for d in days])
        for i in range(14, len(days)):
            window = vals[max(0, i - 14):i]
            window = window[~np.isnan(window)]
            if len(window) < 7:
                continue
            med = float(np.median(window))
            mad = float(np.median(np.abs(window - med))) * 1.4826
            if mad < 1e-9:
                mad = float(np.std(window)) or 1e-9
            v = vals[i]
            if np.isnan(v):
                continue
            z = (v - med) / mad
            if abs(z) < 3.0:
                continue
            date = days[i]["date"]
            exists = await db.anomalies.find_one({"metric": metric, "date": date})
            if exists:
                continue
            severity = "critical" if abs(z) >= 5 else ("high" if abs(z) >= 4 else "medium")
            await db.anomalies.insert_one({
                "id": str(uuid.uuid4()), "metric": metric, "date": date,
                "value": round(float(v), 4), "expected_median": round(med, 4),
                "score": round(float(z), 2), "severity": severity,
                "direction": "spike" if z > 0 else "drop",
                "status": "open", "detected_at": datetime.now(timezone.utc),
                "window": "trailing_14d_robust_z",
            })
            new += 1
    return {"new_anomalies": new, "scanned_metrics": METRICS, "days": len(days)}


async def investigate(anomaly_id: str) -> dict:
    """Build the evidence workspace: facts from data + ranked hypotheses."""
    anomaly = await db.anomalies.find_one({"id": anomaly_id})
    if not anomaly:
        raise ValueError("anomaly not found")
    date = anomaly["date"]
    metric = anomaly["metric"]
    d0 = datetime.fromisoformat(date)
    win_start = d0 - timedelta(days=3)
    win_end = d0 + timedelta(days=3)

    # ---- OBSERVED FACTS (each traced to its source collection) ----
    facts: list[dict] = []
    facts.append({
        "fact": f"{metric} on {date} was {anomaly['value']} vs expected ≈{anomaly['expected_median']} "
                f"(robust z = {anomaly['score']}, {anomaly['direction']})",
        "source": "gold_daily_metrics", "kind": "metric",
    })
    series = await db.gold_daily_metrics.find(
        {"date": {"$gte": win_start.date().isoformat(), "$lte": win_end.date().isoformat()}}
    ).sort("date", 1).to_list(10)
    facts.append({"fact": f"{len(series)} daily metric rows in the ±3d window",
                  "source": "gold_daily_metrics", "kind": "window",
                  "series": [{"date": s["date"], "revenue": s.get("revenue"),
                              "orders": s.get("orders_total"), "aov": s.get("aov"),
                              "cancellation_rate": s.get("cancellation_rate"),
                              "on_time_rate": s.get("on_time_rate")} for s in series]})

    day_orders = await db.silver_orders.find({"order_date": {
        "$gte": datetime.fromisoformat(date).replace(tzinfo=timezone.utc) - timedelta(hours=12),
        "$lt": datetime.fromisoformat(date).replace(tzinfo=timezone.utc) + timedelta(hours=36)}}) \
        .sort("order_date", 1).to_list(200_000)
    affected = len(day_orders)
    sample_ids = [o["id"] for o in day_orders[:25]]
    cancelled = sum(1 for o in day_orders if o.get("status") == "cancelled")
    facts.append({"fact": f"{affected} orders recorded on {date}; {cancelled} cancelled",
                  "source": "silver_orders", "kind": "affected_records",
                  "sample_ids": sample_ids})

    region_moves = []
    target = next((s for s in series if s["date"] == date), None)
    if target and series:
        baseline_rows = [s for s in series if s["date"] != date]
        for region, vals in (target.get("region_metrics") or {}).items():
            base_rev = [ (s.get("region_metrics") or {}).get(region, {}).get("revenue", 0) for s in baseline_rows ]
            base = float(np.mean(base_rev)) if base_rev else 0.0
            if base > 0:
                move = round((vals["revenue"] - base) / base * 100, 1)
                region_moves.append({"region": region, "revenue": vals["revenue"], "vs_window_avg_pct": move})
        region_moves.sort(key=lambda r: -abs(r["vs_window_avg_pct"]))
    if region_moves:
        facts.append({"fact": "Regional revenue moves vs the ±3d window average",
                      "source": "gold_daily_metrics.region_metrics", "kind": "segments",
                      "regions": region_moves[:6]})

    # correlated signals
    incidents = await db.incidents.find({"detected_at": {"$gte": win_start, "$lte": win_end}}) \
        .sort("detected_at", -1).limit(10).to_list(10)
    if incidents:
        facts.append({"fact": f"{len(incidents)} platform incidents detected in the window",
                      "source": "incidents", "kind": "incidents",
                      "incidents": [{"id": i["id"], "kind": i["kind"], "severity": i["severity"],
                                     "title": i["title"]} for i in incidents]})
    runs = await db.pipeline_runs.find({"started_at": {"$gte": win_start, "$lte": win_end}}) \
        .sort("started_at", -1).limit(10).to_list(10)
    low_q = [r for r in runs if (r.get("quality") or {}).get("overall_score", 1) < 0.95]
    if low_q:
        facts.append({"fact": f"{len(low_q)} pipeline runs in the window scored below 0.95 quality",
                      "source": "pipeline_runs", "kind": "pipeline",
                      "runs": [{"id": r["id"], "score": (r.get("quality") or {}).get("overall_score"),
                                "started": str(r.get("started_at"))} for r in low_q]})
    gen_runs = await db.factory_runs.find({
        "created_at": {"$gte": win_start, "$lte": win_end},
        "config.scenario": {"$ne": "baseline"}}).to_list(10)
    if gen_runs:
        facts.append({"fact": f"{len(gen_runs)} non-baseline generation scenario(s) ran in the window",
                      "source": "factory_runs", "kind": "generation",
                      "runs": [{"id": g["id"], "scenario": g["config"]["scenario"], "kind": g["kind"]} for g in gen_runs]})

    # ---- HYPOTHESES (inference, ranked, each tied to evidence) ----
    hypotheses: list[dict] = []
    ots = next((s.get("on_time_rate") for s in series if s["date"] == date), None)
    ots_base = float(np.mean([s.get("on_time_rate") for s in series if s.get("on_time_rate") is not None and s["date"] != date])) \
        if series else None
    if metric == "cancellation_rate" and ots is not None and ots_base is not None and ots < ots_base - 0.03:
        hypotheses.append({"hypothesis": "Fulfilment delays are driving cancellations up",
                           "confidence": 0.72, "basis": "on-time rate fell materially on the same date",
                           "evidence": ["silver_shipments", "gold_daily_metrics"], "label": "hypothesis"})
    if metric == "revenue" and region_moves and abs(region_moves[0]["vs_window_avg_pct"]) > 25:
        top = region_moves[0]
        hypotheses.append({"hypothesis": f"Concentrated move in {top['region']} (not a global effect)",
                           "confidence": 0.66, "basis": f"{top['region']} moved {top['vs_window_avg_pct']}% vs window average",
                           "evidence": ["gold_daily_metrics.region_metrics"], "label": "hypothesis"})
    if low_q:
        hypotheses.append({"hypothesis": "Partial data quality degradation during ingestion",
                           "confidence": 0.58, "basis": f"{len(low_q)} pipeline runs under 0.95 quality in window",
                           "evidence": ["pipeline_runs", "quarantine"], "label": "hypothesis"})
    if gen_runs:
        hypotheses.append({"hypothesis": f"Business scenario simulation effect ({gen_runs[0]['config']['scenario']})",
                           "confidence": 0.8, "basis": "a non-baseline generation scenario ran inside the window",
                           "evidence": ["factory_runs"], "label": "hypothesis"})
    if incidents:
        kinds = {i["kind"] for i in incidents}
        hypotheses.append({"hypothesis": f"Operational incident spillover ({', '.join(sorted(kinds))})",
                           "confidence": 0.61, "basis": f"{len(incidents)} incidents overlap the window",
                           "evidence": ["incidents"], "label": "hypothesis"})
    if not hypotheses:
        hypotheses.append({"hypothesis": "Unexplained variance — manual review recommended",
                           "confidence": 0.2, "basis": "no correlated signals above threshold",
                           "evidence": [], "label": "hypothesis"})

    inv = {
        "id": str(uuid.uuid4()), "anomaly_id": anomaly_id,
        "metric": metric, "date": date, "status": "investigated",
        "facts": facts, "hypotheses": hypotheses,
        "affected_record_count": affected, "affected_record_ids": sample_ids,
        "top_hypothesis": hypotheses[0]["hypothesis"],
        "created_at": datetime.now(timezone.utc), "ai_narrative": None, "ai_used": False,
    }
    await db.investigations.insert_one(inv)
    await db.anomalies.update_one({"id": anomaly_id}, {"$set": {"status": "investigating"}})
    return inv


async def list_investigations(limit: int = 30) -> list[dict]:
    return await db.investigations.find({}).sort("created_at", -1).limit(limit).to_list(limit)


async def get_investigation(inv_id: str) -> dict | None:
    return await db.investigations.find_one({"id": inv_id})


async def list_anomalies(status: str | None = None, limit: int = 50) -> list[dict]:
    query = {"status": status} if status else {}
    return await db.anomalies.find(query).sort("detected_at", -1).limit(limit).to_list(limit)
