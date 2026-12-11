"""Executive, supply-chain, customer and product analytics over real Gold/Silver data."""

from __future__ import annotations

from datetime import datetime, timezone

import numpy as np
from fastapi import APIRouter

from lib.db import db
from engine.twin import _kpi_snapshot

router = APIRouter(prefix="/analytics", tags=["analytics"])


@router.get("/exec")
async def executive():
    snap = await _kpi_snapshot()
    series = await db.gold_daily_metrics.find({}, {
        "_id": 0, "date": 1, "revenue": 1, "orders_total": 1, "aov": 1,
        "cancellation_rate": 1, "on_time_rate": 1, "active_customers": 1, "new_customers": 1,
    }).sort("date", 1).limit(120).to_list(120)
    latest = await db.gold_daily_metrics.find_one(sort=[("date", -1)])
    gen_summary = {
        "runs": await db.factory_runs.count_documents({}),
        "events": (await db.factory_runs.aggregate([
            {"$group": {"_id": None, "events": {"$sum": "$stats.events"}}}]).to_list(1) or [{}])[0].get("events", 0),
        "pipeline_runs": await db.pipeline_runs.count_documents({}),
    }
    return {
        "kpis": snap,
        "series": series,
        "category_revenue": (latest or {}).get("category_revenue", {}),
        "region_metrics": (latest or {}).get("region_metrics", {}),
        "generation_summary": gen_summary,
    }


@router.get("/supply-chain")
async def supply_chain():
    scorecard = await db.gold_supplier_scorecard.find({}, {"_id": 0}).sort("on_time_rate", 1).limit(40).to_list(40)
    series = await db.gold_daily_metrics.find({}, {
        "_id": 0, "date": 1, "on_time_rate": 1, "avg_transit_days": 1, "shipments": 1,
    }).sort("date", 1).limit(120).to_list(120)
    low_stock = await db.silver_products.find({"low_stock": True}, {
        "_id": 0, "id": 1, "name": 1, "sku": 1, "category": 1, "stock_level": 1,
        "reorder_point": 1, "supplier_id": 1}).sort("stock_level", 1).limit(20).to_list(20)
    product_count = await db.silver_products.estimated_document_count()
    stock_value = 0.0
    async for p in db.silver_products.find({}, {"stock_level": 1, "unit_cost": 1}):
        stock_value += float(p.get("stock_level", 0)) * float(p.get("unit_cost", 0))
    return {
        "scorecard": scorecard,
        "series": series,
        "low_stock": low_stock,
        "summary": {"suppliers": len(scorecard), "products": product_count,
                    "inventory_value": round(stock_value, 2),
                    "avg_on_time": round(float(np.mean([s["on_time_rate"] for s in scorecard])) if scorecard else 0.0, 4)},
    }


@router.get("/customers")
async def customers():
    top = await db.gold_customer_360.find({}, {"_id": 0}).sort("revenue", -1).limit(50).to_list(50)
    seg = await db.gold_customer_360.aggregate([
        {"$group": {"_id": "$segment", "customers": {"$sum": 1}, "revenue": {"$sum": "$revenue"}}},
        {"$sort": {"revenue": -1}}]).to_list(10)
    total_customers = await db.silver_customers.estimated_document_count()
    return {"top": top, "segments": seg, "total_customers": total_customers}


@router.get("/products")
async def products():
    latest = await db.gold_daily_metrics.find_one(sort=[("date", -1)])
    cat_rev = sorted((latest or {}).get("category_revenue", {}).items(), key=lambda kv: -kv[1])
    low = await db.silver_products.find({"low_stock": True}).sort("stock_level", 1).limit(15).to_list(15)
    top_priced = await db.silver_products.find({}).sort("unit_price", -1).limit(10).to_list(10)
    return {"category_revenue": [{"category": k, "revenue": v} for k, v in cat_rev],
            "low_stock": [{k: p.get(k) for k in ("id", "name", "sku", "stock_level", "reorder_point", "category")}
                          for p in low],
            "top_priced": [{k: p.get(k) for k in ("id", "name", "category", "unit_price", "stock_level")}
                           for p in top_priced],
            "total_products": await db.silver_products.estimated_document_count()}
