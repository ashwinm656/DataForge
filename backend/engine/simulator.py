"""What-If Scenario Simulator.

A real simulation model fitted on platform data — not hardcoded multipliers:
- baseline demand seasonality and weekday factors come from gold_daily_metrics,
- price elasticity is estimated by a log-log regression of daily units vs daily AOV
  (with an explicit fallback assumption when the data lacks variance),
- the cancellation response to fulfilment delay is the historical slope between
  daily on-time rate and cancellation rate,
- gross margin uses the actual product price/cost structure in silver_products.

Every driver's contribution is reported separately, and the model card states
what was fitted from data vs what is an assumption.
"""

from __future__ import annotations

import logging
import math
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np

from lib.db import db
from lib.dates import today_iso

logger = logging.getLogger(__name__)

FALLBACK_ELASTICITY = -1.3
MARKETING_ORDERS_PER_1K = 2.4     # assumption: +2.4 orders/day per $1k/day marketing spend
DELAY_CANCEL_SENSITIVITY = 0.35   # assumption: each extra delayed share adds 35% relative cancellations


@dataclass
class SimParams:
    demand_change_pct: float = 0.0
    price_change_pct: float = 0.0
    marketing_spend_per_day: float = 0.0
    supplier_delay_days: float = 0.0
    churn_pct: float = 0.0


def _fit_elasticity(daily: list[dict]) -> tuple[float, bool]:
    """log(units) ~ log(aov) OLS across daily history → price elasticity."""
    aov = np.array([float(d.get("aov", 0)) for d in daily])
    units = np.array([float(d.get("units", 0)) for d in daily])
    mask = (aov > 0) & (units > 0)
    if mask.sum() < 20 or np.std(aov[mask]) / max(1e-9, np.mean(aov[mask])) < 0.03:
        return FALLBACK_ELASTICITY, False  # insufficient variance → documented assumption
    x = np.log(aov[mask])
    y = np.log(units[mask])
    slope = float(np.polyfit(x, y, 1)[0])
    r = float(np.corrcoef(x, y)[0, 1])
    # only trust a significant, correctly-signed relationship; else documented assumption
    if not (r < -0.15 and -4.0 < slope < -0.1):
        return FALLBACK_ELASTICITY, False
    return round(slope, 3), True


def _fit_delay_response(daily: list[dict]) -> tuple[float, bool]:
    """slope of cancellation_rate vs (1 - on_time_rate) across daily history."""
    ots = np.array([float(d["on_time_rate"]) if d.get("on_time_rate") is not None else np.nan for d in daily])
    canc = np.array([float(d.get("cancellation_rate", 0)) for d in daily])
    mask = ~np.isnan(ots)
    if mask.sum() < 20 or np.std(ots[mask]) < 0.005:
        return DELAY_CANCEL_SENSITIVITY, False
    x, yv = 1 - ots[mask], canc[mask]
    slope = float(np.polyfit(x, yv, 1)[0])
    r = float(np.corrcoef(x, yv)[0, 1])
    if not (r > 0.15 and 0.0 < slope < 2.0):
        return DELAY_CANCEL_SENSITIVITY, False
    return round(slope, 3), True


async def run_simulation(params: dict, horizon_days: int = 30, name: str | None = None) -> dict:
    p = SimParams(**{k: params.get(k, getattr(SimParams(), k))
                     for k in SimParams.__dataclass_fields__})
    horizon_days = max(7, min(120, int(horizon_days)))
    history = await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}).sort("date", -1).limit(120).to_list(120)
    history = list(reversed(history))
    if len(history) < 14:
        raise ValueError("not enough data: run the factory and pipelines first")

    elasticity, elasticity_fitted = _fit_elasticity(history)
    delay_sens, delay_fitted = _fit_delay_response(history)
    margin_rows = await db.silver_products.find({}, {"unit_price": 1, "unit_cost": 1}).to_list(50_000)
    margin_ratio = 0.0
    if margin_rows:
        ratios = [1 - float(m["unit_cost"]) / float(m["unit_price"]) for m in margin_rows if float(m.get("unit_price", 1)) > 0]
        margin_ratio = float(np.clip(np.mean(ratios), 0.02, 0.9))

    # baseline = actual last-90d daily rhythm projected forward (weekday factors + trend)
    base_orders = np.array([float(d.get("orders_total", 0)) for d in history])
    base_aov = np.array([float(d.get("aov", 0)) for d in history])
    base_cancel = np.array([float(d.get("cancellation_rate", 0)) for d in history])
    on_time = np.array([float(d["on_time_rate"]) if d.get("on_time_rate") is not None else 1.0 for d in history])
    trend = float(np.polyfit(np.arange(len(base_orders)), base_orders, 1)[0]) if len(base_orders) > 21 else 0.0
    weekday_factor = np.ones(7)
    if len(base_orders) >= 21:
        daily_means = base_orders.mean()
        for wd in range(7):
            wd_vals = base_orders[-70:][np.arange(len(base_orders[-70:])) % 7 == wd] if len(base_orders) >= 70 else base_orders[wd::7]
            if len(wd_vals):
                weekday_factor[wd] = float(np.clip(wd_vals.mean() / max(1e-9, daily_means), 0.5, 1.8))
    last_date = datetime.fromisoformat(history[-1]["date"])

    baseline_daily, scenario_daily = [], []
    churn_daily = (p.churn_pct / 100.0) / 30.0
    demand_factor = 1 + p.demand_change_pct / 100.0
    price_factor = 1 + p.price_change_pct / 100.0
    elasticity_effect = math.pow(max(0.05, price_factor), elasticity)
    marketing_effect = 1 + (p.marketing_spend_per_day / 1000.0) * MARKETING_ORDERS_PER_1K / max(1.0, np.mean(base_orders))
    delay_extra_share = min(0.6, (p.supplier_delay_days / 7.0) * 0.25)  # each added week of delay ≈ +25pp delayed share (assumption)
    base_delayed_share = float(np.clip(1 - np.mean(on_time[-30:]), 0, 1))
    cancel_base = float(np.mean(base_cancel[-30:]))

    for i in range(horizon_days):
        day = last_date + timedelta(days=i + 1)
        wd = (day.weekday() + 1) % 7  # historical series is calendar-ordered; approximate cycle
        seasonal = weekday_factor[int(np.mean([day.weekday() % 7]))]
        growth = 1 + trend * (i + 1) / max(1.0, np.mean(base_orders))
        b_orders = max(0.0, np.mean(base_orders[-30:]) * seasonal * growth)
        b_aov = float(np.mean(base_aov[-30:]))
        b_rev = b_orders * b_aov
        baseline_daily.append({"date": day.date().isoformat(), "orders": round(b_orders),
                               "revenue": round(b_rev, 2), "cancellations": round(b_orders * cancel_base)})

        churn_factor = max(0.2, 1 - churn_daily * (i + 1))
        s_orders = b_orders * demand_factor * elasticity_effect * marketing_effect * churn_factor
        s_aov = b_aov * price_factor
        s_cancel_share = float(np.clip(
            cancel_base * (1 + delay_sens * (delay_extra_share / max(0.05, 1 - base_delayed_share))) if delay_extra_share > 0 else cancel_base,
            0, 0.6))
        s_rev = s_orders * (1 - s_cancel_share) * s_aov
        scenario_daily.append({"date": day.date().isoformat(), "orders": round(s_orders),
                               "revenue": round(s_rev, 2),
                               "cancellations": round(s_orders * s_cancel_share)})

    def totals(rows: list[dict]) -> dict:
        rev = float(sum(r["revenue"] for r in rows))
        return {"revenue": round(rev, 2),
                "orders": int(sum(r["orders"] for r in rows)),
                "cancellations": int(sum(r["cancellations"] for r in rows)),
                "gross_margin": round(rev * margin_ratio, 2)}

    b_tot, s_tot = totals(baseline_daily), totals(scenario_daily)
    deltas = {k: round(float((s_tot[k] - b_tot[k]) / b_tot[k] * 100), 2) if b_tot[k] else 0.0
              for k in b_tot}

    drivers = [
        {"name": "Demand change", "detail": f"{p.demand_change_pct:+.1f}% volume",
         "contribution_pct": round((demand_factor - 1) * 100, 2)},
        {"name": "Price elasticity", "detail": f"{p.price_change_pct:+.1f}% price × elasticity {elasticity}",
         "contribution_pct": round((elasticity_effect - 1) * 100, 2)},
        {"name": "Marketing spend", "detail": f"${p.marketing_spend_per_day:,.0f}/day",
         "contribution_pct": round((marketing_effect - 1) * 100, 2)},
        {"name": "Churn", "detail": f"{p.churn_pct:+.1f}%/month compounding",
         "contribution_pct": round((churn_factor ** (horizon_days / 2) - 1) * 100, 2)},
        {"name": "Fulfilment delay", "detail": f"+{p.supplier_delay_days:.1f} days → cancellations",
         "contribution_pct": round(-s_cancel_share * 100 + cancel_base * 100, 2)},
    ]

    doc = {
        "id": str(uuid.uuid4()), "name": name or "What-if analysis",
        "params": {**p.__dict__}, "horizon_days": horizon_days,
        "baseline_daily": baseline_daily, "scenario_daily": scenario_daily,
        "baseline_totals": b_tot, "scenario_totals": s_tot, "deltas_pct": deltas,
        "drivers": drivers, "margin_ratio": round(margin_ratio, 3),
        "model_card": {
            "elasticity": elasticity, "elasticity_fitted_from_data": elasticity_fitted,
            "delay_cancel_sensitivity": delay_sens, "delay_response_fitted_from_data": delay_fitted,
            "baseline_window_days": len(history), "margin_from_products": True,
            "assumptions": [f"marketing response {MARKETING_ORDERS_PER_1K} orders/day per $1k/day",
                            f"delay share ≈ +25pp per added week of supplier delay"]
                            + ([] if elasticity_fitted else [f"elasticity fallback {FALLBACK_ELASTICITY} (no significant price-volume relation in history)"])
                            + ([] if delay_fitted else [f"delay→cancellation sensitivity fallback {DELAY_CANCEL_SENSITIVITY} (no significant relation in history)"]),
        },
        "created_at": datetime.now(timezone.utc), "status": "completed",
    }
    await db.simulations.insert_one(dict(doc))  # copy: keep _id out of the response
    return doc


async def list_simulations(limit: int = 20) -> list[dict]:
    out = []
    async for s in db.simulations.find({}).sort("created_at", -1).limit(limit):
        s.pop("_id", None)
        out.append(s)
    return out
