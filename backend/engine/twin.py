"""Autonomous Enterprise Digital Twin.

The twin is a continuously evolving view of the synthetic enterprise built
purely from platform data: every tick reads the latest Gold metrics, diffs them
against the previous tick and the prior period, and records which business
events moved which KPIs. Twin events reference the entities involved, so the UI
can show how events propagate into connected entities and enterprise KPIs.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from lib.db import db
from lib.dates import today_iso

logger = logging.getLogger(__name__)


def _pct(cur: float, prev: float) -> float:
    if prev is None or prev == 0:
        return 0.0
    return round((cur - prev) / prev * 100.0, 2)


async def _kpi_snapshot() -> dict:
    """KPIs for today-so-far plus the last 7 / prior 7 COMPLETED days (server-anchored)."""
    today_str = today_iso()
    today = await db.gold_daily_metrics.find_one({"date": today_str}) or {}
    days = await db.gold_daily_metrics.find({"date": {"$lt": today_str}}).sort("date", -1).limit(60).to_list(60)
    if not days:
        return {}
    days = list(reversed(days))  # oldest → newest
    latest_complete = days[-1]
    last7 = days[-7:]
    prior7 = days[-14:-7] if len(days) >= 14 else []

    def agg(rows: list[dict]) -> dict:
        rev = sum(float(r.get("revenue", 0)) for r in rows)
        orders = sum(int(r.get("orders_total", 0)) for r in rows)
        cancels = sum(int(r.get("orders_cancelled", 0)) for r in rows)
        returns = sum(int(r.get("orders_returned", 0)) for r in rows)
        completed = sum(int(r.get("orders_completed", 0)) for r in rows)
        ots = [float(r["on_time_rate"]) for r in rows if r.get("on_time_rate") is not None]
        return {
            "revenue": round(rev, 2), "orders": orders, "completed": completed,
            "cancellation_rate": round(cancels / orders, 4) if orders else 0.0,
            "return_rate": round(returns / orders, 4) if orders else 0.0,
            "aov": round(rev / completed, 2) if completed else 0.0,
            "on_time_rate": round(sum(ots) / len(ots), 4) if ots else None,
            "active_customers": int(latest_complete.get("active_customers", 0)) if rows is last7 else 0,
        }

    inv = await db.gold_daily_metrics.find_one({"inventory_value": {"$exists": True}}, sort=[("date", -1)]) or {}
    snap = {
        "today": agg([today]) if today else agg([]),
        "last7": agg(last7),
        "prior7": agg(prior7) if prior7 else None,
        "latest_date": latest_complete.get("date"),
        "today_date": today_str,
        "inventory_value": inv.get("inventory_value"),
        "low_stock_count": inv.get("low_stock_count"),
    }
    if snap["prior7"]:
        for k in ("revenue", "orders", "aov", "cancellation_rate"):
            snap[f"delta_{k}_vs_prior7_pct"] = _pct(snap["last7"][k], snap["prior7"][k])
    return snap


async def tick() -> dict | None:
    """One twin heartbeat: KPI snapshot + deltas + notable effects."""
    prev = await db.twin_ticks.find_one(sort=[("tick", -1)])
    snap = await _kpi_snapshot()
    if not snap:
        return None
    tick_no = (prev["tick"] + 1) if prev else 1
    now = datetime.now(timezone.utc)
    deltas = {}
    if prev and prev.get("kpis", {}).get("last7"):
        prev7 = prev["kpis"]["last7"]
        for k in ("revenue", "orders", "aov", "cancellation_rate"):
            deltas[k] = _pct(snap["last7"][k], prev7.get(k, 0))

    events: list[dict] = []
    # KPI moves vs the previous twin tick (the "what changed because of what")
    for k, label in (("revenue", "Revenue"), ("orders", "Order volume"),
                     ("aov", "Average order value"), ("cancellation_rate", "Cancellation rate")):
        d = deltas.get(k)
        if d is None or abs(d) < 2.0:
            continue
        direction = "up" if d > 0 else "down"
        events.append({
            "id": f"twin-{tick_no}-{k}", "at": now, "kind": "kpi_move",
            "title": f"{label} {direction} {abs(d)}% week-over-week",
            "effect": f"{label} now at {snap['last7'][k]}",
            "entity_refs": [], "severity": "info" if abs(d) < 12 else "warning",
        })
    # open incidents surface in the twin
    open_incidents = await db.incidents.find({"status": "open"}).sort("detected_at", -1).limit(5).to_list(5)
    for inc in open_incidents:
        events.append({
            "id": f"twin-{tick_no}-inc-{inc['id'][:8]}", "at": now, "kind": "incident",
            "title": f"{inc['title']} ({inc['severity']})",
            "effect": f"Affects {inc.get('entity_type', 'entity')} {inc.get('entity_id', '')[:18]}",
            "entity_refs": [{"type": inc.get("entity_type"), "id": inc.get("entity_id")}],
            "severity": inc["severity"],
        })
    if snap.get("low_stock_count"):
        events.append({
            "id": f"twin-{tick_no}-stock", "at": now, "kind": "inventory",
            "title": f"{snap['low_stock_count']} products below reorder point",
            "effect": "Replenishment risk across connected suppliers",
            "entity_refs": [], "severity": "warning" if snap["low_stock_count"] > 10 else "info",
        })

    doc = {"tick": tick_no, "at": now, "kpis": snap, "deltas_vs_prev": deltas,
           "events_count": len(events)}
    await db.twin_ticks.insert_one(doc)
    if events:
        await db.twin_events.insert_many([{**e, "tick": tick_no} for e in events])
    # trim the twin's event memory (bounded operational log, newest kept)
    return doc


async def live() -> dict:
    latest = await db.twin_ticks.find_one(sort=[("tick", -1)])
    if not latest:
        latest = await tick()
    events = await db.twin_events.find({}).sort("at", -1).limit(30).to_list(30)
    history = await db.twin_ticks.find({}, {"kpis.last7.revenue": 1, "kpis.last7.orders": 1, "kpis.last7.aov": 1, "kpis.last7.cancellation_rate": 1, "tick": 1, "at": 1}) \
        .sort("tick", -1).limit(48).to_list(48)
    history = list(reversed(history))

    # entity health from real data
    low_stock = await db.silver_products.find(
        {"low_stock": True}, {"id": 1, "name": 1, "stock_level": 1, "reorder_point": 1, "supplier_id": 1}
    ).sort("stock_level", 1).limit(8).to_list(8)
    risky_suppliers = await db.gold_supplier_scorecard.find(
        {"on_time_rate": {"$lt": 0.8}}).sort("on_time_rate", 1).limit(6).to_list(6)
    top_customers = await db.gold_customer_360.find({}).sort("revenue", -1).limit(6).to_list(6)
    recent_orders = await db.silver_orders.find({}, {"id": 1, "order_date": 1, "status": 1, "total_amount": 1, "region": 1}) \
        .sort("order_date", -1).limit(10).to_list(10)

    return {
        "latest_tick": {k: latest[k] for k in ("tick", "at", "kpis", "deltas_vs_prev")} if latest else None,
        "events": [{**e, "_id": str(e["_id"])} for e in events],
        "history": [{k: h[k] for k in ("tick", "at", "kpis")} for h in history],
        "entity_health": {
            "low_stock": [{k: p[k] for k in ("id", "name", "stock_level", "reorder_point")} for p in low_stock],
            "risky_suppliers": [{k: s[k] for k in ("id", "name", "on_time_rate", "avg_transit_days")} for s in risky_suppliers],
            "top_customers": [{k: c[k] for k in ("customer_id", "name", "segment", "revenue", "orders")} for c in top_customers],
            "recent_orders": [{k: o[k] for k in ("id", "order_date", "status", "total_amount", "region")} for o in recent_orders],
        },
    }


async def tick_loop() -> None:
    """Runtime loop body: tick when there is data (cheap no-op otherwise)."""
    try:
        await tick()
    except Exception:
        logger.exception("twin tick failed")
