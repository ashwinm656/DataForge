"""Medallion architecture engine — Bronze → Silver → Gold.

Bronze: immutable landing of every event (stream consumer or bulk batch connector).
Silver: pandas-driven cleaning, validation, de-duplication, enrichment and
        constraint enforcement; failing rows are quarantined with reasons, not
        silently dropped. Every stage records real quality checks
        (completeness / uniqueness / validity / referential integrity).
Gold:   business aggregates — daily enterprise metrics, Customer-360, supplier
        scorecards — recomputed from real silver rows on watermark state.
        Gold marts are rebuilt by upserting fresh rows and removing only stale
        derived rows (keyed `$nin` cleanup) — never a blanket wipe of data.

Pipeline runs persist layer stats + quality results into `pipeline_runs` and the
catalog into `datasets`. Everything here reads and writes real collections.
"""

from __future__ import annotations

import asyncio
import logging
import math
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np
import pandas as pd
from bson import ObjectId
from pymongo import ReplaceOne
from pymongo.errors import BulkWriteError

from lib.db import db
from lib.settings import get_settings
from engine import lake

logger = logging.getLogger(__name__)

ORDER_STATUSES = {"delivered", "shipped", "paid", "placed", "cancelled", "returned", "unknown"}
CHUNK = 2000

DATASET_SCHEMA: dict[str, list[str]] = {
    "bronze_events": ["event_id", "topic", "type", "entity_id", "payload", "occurred_at", "via_stream", "ingested_at"],
    "silver_customers": ["id", "name", "email", "segment", "region", "country", "credit_limit", "status", "signup_date"],
    "silver_suppliers": ["id", "name", "region", "category", "reliability_score", "lead_time_days"],
    "silver_products": ["id", "name", "sku", "category", "unit_price", "unit_cost", "supplier_id", "stock_level", "reorder_point"],
    "silver_orders": ["id", "customer_id", "order_date", "status", "channel", "region", "item_count", "units", "total_amount", "quality_flags"],
    "silver_order_items": ["id", "order_id", "product_id", "quantity", "unit_price", "line_total"],
    "silver_shipments": ["id", "order_id", "ship_date", "carrier", "promised_days", "transit_days", "on_time", "status"],
    "silver_payments": ["id", "order_id", "customer_id", "amount", "method", "status", "paid_at"],
    "gold_daily_metrics": ["date", "revenue", "orders_total", "orders_completed", "cancellation_rate", "aov", "active_customers", "on_time_rate"],
    "gold_customer_360": ["customer_id", "name", "segment", "region", "orders", "revenue", "last_order_date"],
    "gold_supplier_scorecard": ["id", "name", "region", "shipments", "on_time_rate", "avg_transit_days"],
}


# ---------------------------------------------------------------- bronze
async def ingest_bulk(events: list[dict], run_id: str) -> int:
    """Batch-connector path: land events straight into Bronze (used for bulk
    historical runs whose volume would overflow the stream ring buffer)."""
    now = datetime.now(timezone.utc)
    docs = [{
        "event_id": ev["id"],
        "topic": ev["topic"],
        "type": ev["type"],
        "entity_id": ev.get("entity_id", ""),
        "payload": ev["payload"],
        "occurred_at": ev.get("occurred_at", now),
        "seed": ev.get("seed", ""),
        "via_stream": False,
        "ingested_at": now,
        "batch_id": run_id,
    } for ev in events]
    landed = 0
    for i in range(0, len(docs), CHUNK):
        chunk = docs[i:i + CHUNK]
        try:
            await db.bronze_events.insert_many(chunk, ordered=False)
            landed += len(chunk)
        except BulkWriteError as exc:
            landed += len(chunk) - len(exc.details.get("writeErrors", []))
    return landed


# ---------------------------------------------------------------- helpers
def _py(v: Any) -> Any:
    """BSON-safe conversion of numpy/pandas scalars."""
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, np.floating):
        return None if np.isnan(v) else float(v)
    if isinstance(v, pd.Timestamp):
        return None if pd.isna(v) else v.to_pydatetime()
    if isinstance(v, float) and np.isnan(v):
        return None
    return v


def _clean_doc(doc: dict) -> dict:
    return {k: _py(v) for k, v in doc.items() if not k.startswith("_")}


def _num(v: Any) -> float | None:
    """Fast scalar numeric coercion (None for non-numeric / NaN)."""
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float, np.integer, np.floating)):
        f = float(v)
        return None if math.isnan(f) else f
    try:
        f = float(str(v))
        return None if math.isnan(f) else f
    except (TypeError, ValueError):
        return None


def _when(v: Any) -> datetime | None:
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    if isinstance(v, str):
        try:
            d = datetime.fromisoformat(v.replace("Z", "+00:00"))
            return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


async def _bulk_upsert(coll_name: str, docs: list[dict]) -> int:
    if not docs:
        return 0
    ops = [ReplaceOne({"id": d["id"]}, d, upsert=True) for d in docs]
    written = 0
    for i in range(0, len(ops), CHUNK):
        try:
            await db[coll_name].bulk_write(ops[i:i + CHUNK], ordered=False)
            written += len(ops[i:i + CHUNK])
        except BulkWriteError as exc:
            logger.warning("bulk upsert %s partial: %s errors", coll_name, len(exc.details.get("writeErrors", [])))
    return written


async def _quarantine(rows: list[dict], topic: str, reason: str, run_id: str, layer: str = "silver") -> None:
    """Idempotent: the same record failing the same rule again (e.g. a full re-run) is not
    quarantined twice. Rows without an id cannot be keyed, so they are always inserted."""
    if not rows:
        return
    from pymongo import UpdateOne

    now = datetime.now(timezone.utc)
    docs = [{
        "id": str(uuid.uuid4()), "layer": layer, "topic": topic, "reason": reason,
        "entity_id": str(r.get("id") or r.get("entity_id") or ""),
        "payload_snippet": {k: _py(r.get(k)) for k in list(r)[:12]},
        "run_id": run_id, "at": now,
    } for r in rows]
    keyed = [d for d in docs if d["entity_id"]]
    unkeyed = [d for d in docs if not d["entity_id"]]
    ops = [UpdateOne({"topic": d["topic"], "reason": d["reason"], "entity_id": d["entity_id"]},
                     {"$setOnInsert": d}, upsert=True) for d in keyed]
    for i in range(0, len(ops), CHUNK):
        await db.quarantine.bulk_write(ops[i:i + CHUNK], ordered=False)
    for i in range(0, len(unkeyed), CHUNK):
        await db.quarantine.insert_many(unkeyed[i:i + CHUNK], ordered=False)


def _quality_check(name: str, df: pd.DataFrame, critical: list[str],
                   validity: pd.Series | None, refs: pd.Series | None, rejected: int = 0) -> dict:
    """Score a dataset batch. `rejected` = rows of this batch already quarantined, so validity is measured
    against everything that arrived (kept + quarantined), not only the survivors."""
    total = len(df) + rejected
    empty = {"dataset": name, "rows": int(len(df)), "rejected": int(rejected), "completeness": 0.0, "uniqueness": 0.0,
             "validity": 0.0, "referential_integrity": 0.0, "overall_score": 0.0}
    if total == 0 or len(df) == 0:
        return empty
    completeness = float(df[critical].notna().mean().mean()) if critical else 1.0
    uniqueness = float(1.0 - df["id"].duplicated().mean()) if "id" in df else 1.0
    valid_kept = float(validity.sum()) if validity is not None and len(validity) else float(len(df))
    val = valid_kept / total
    ref = float(refs.mean()) if refs is not None and len(refs) else 1.0
    for v in (completeness, uniqueness, val, ref):
        if np.isnan(v):
            return empty
    overall = round(0.3 * completeness + 0.2 * uniqueness + 0.25 * val + 0.25 * ref, 4)
    return {"dataset": name, "rows": int(len(df)), "rejected": int(rejected), "completeness": round(completeness, 4),
            "uniqueness": round(uniqueness, 4), "validity": round(val, 4),
            "referential_integrity": round(ref, 4), "overall_score": overall}


# ---------------------------------------------------------------- silver
async def _silver_dims(by_topic: dict[str, list[dict]], run_id: str) -> dict:
    checks: list[dict] = []
    quarantined = 0
    product_ids: set[str] = set()

    for topic, coll in (("customers", "silver_customers"), ("suppliers", "silver_suppliers"),
                        ("products", "silver_products")):
        rows = [dict(ev["payload"]) for ev in by_topic.get(topic, [])]
        df = pd.DataFrame(rows)
        if df.empty:
            checks.append(_quality_check(f"silver_{topic}", df, ["id"], None, None))
            continue
        df = df.drop_duplicates(subset=["id"], keep="first")
        valid = df["id"].notna() & df["name"].notna()
        bad = df[~valid].to_dict("records")
        await _quarantine(bad, topic, f"invalid_{topic}_master_record", run_id)
        quarantined += len(bad)
        good = df[valid]
        docs = [_clean_doc(r) for r in good.to_dict("records")]
        await _bulk_upsert(coll, docs)
        if topic == "products":
            product_ids = {d["id"] for d in docs}
        checks.append(_quality_check(f"silver_{topic}", good, ["id", "name"],
                                     valid.loc[good.index], None, rejected=len(bad)))
    return {"checks": checks, "quarantined": quarantined, "product_ids": product_ids}


async def _silver_orders(by_topic: dict[str, list[dict]], run_id: str,
                         customer_ids: set[str], product_ids: set[str]) -> dict:
    """Clean + validate + enrich orders and their line items (pre-grouped, O(n))."""
    raw = by_topic.get("orders", [])
    items_by_order: dict[str, list[dict]] = {}
    order_rows: list[dict] = []
    quarantined = 0
    dup_count = 0

    for ev in raw:
        p = dict(ev["payload"])
        its = p.pop("items", []) or []
        for it in its:
            it = dict(it)
            it["order_id"] = p.get("id")
            items_by_order.setdefault(p.get("id"), []).append(it)
        order_rows.append(p)

    kept_orders: list[dict] = []
    flat_items: list[dict] = []
    seen: set[str] = set()

    for rec in order_rows:
        oid = rec.get("id")
        if not oid:
            await _quarantine([rec], "orders", "missing_order_id", run_id)
            quarantined += 1
            continue
        if oid in seen:
            dup_count += 1  # de-dup: first write wins
            continue
        seen.add(oid)

        cid = rec.get("customer_id")
        if not cid or (customer_ids and cid not in customer_ids):
            await _quarantine([rec], "orders", "missing_or_unresolvable_customer_ref", run_id)
            quarantined += 1
            continue

        flags: list[str] = []
        valid_items: list[dict] = []
        bad_items: list[dict] = []
        for it in items_by_order.get(oid, []):
            qty = _num(it.get("quantity"))
            price = _num(it.get("unit_price"))
            pid = it.get("product_id")
            if qty is None or qty <= 0 or (product_ids and pid not in product_ids):
                bad_items.append(it)
                continue
            it = dict(it)
            it["quantity"] = int(qty)
            it["unit_price"] = price if price is not None else 0.0
            it["line_total"] = round(it["unit_price"] * it["quantity"], 2)
            valid_items.append(it)
        if bad_items:
            await _quarantine(bad_items, "orders", "invalid_line_item_qty_or_product_ref", run_id)
            quarantined += len(bad_items)
            flags.append("invalid_line_items_removed")

        computed_total = round(sum(it["line_total"] for it in valid_items), 2)
        raw_total = _num(rec.get("total_amount"))
        if raw_total is None:
            flags.append("total_was_not_numeric")
        elif abs(raw_total - computed_total) > 0.01:
            flags.append("total_recomputed")

        status = str(rec.get("status") or "unknown").lower()
        if status not in ORDER_STATUSES:
            status = "unknown"
            flags.append("unknown_status_normalized")

        odate = _when(rec.get("order_date"))
        if odate is None:
            await _quarantine([rec], "orders", "unparseable_order_date", run_id)
            quarantined += 1
            continue

        odoc = {
            "id": oid,
            "customer_id": cid,
            "order_date": odate,
            "status": status,
            "channel": rec.get("channel") or "unknown",
            "region": rec.get("region") or "unknown",
            "currency": rec.get("currency") or "USD",
            "item_count": len(valid_items),
            "units": int(sum(it["quantity"] for it in valid_items)),
            "total_amount": computed_total,
            "discount_rate": _num(rec.get("discount_rate")) or 0.0,
            "quality_flags": flags,
        }
        kept_orders.append(odoc)
        for it in valid_items:
            flat_items.append({
                "id": it.get("id") or f"{oid}:{it.get('product_id')}",
                "order_id": oid,
                "product_id": it.get("product_id"),
                "quantity": it["quantity"],
                "unit_price": it["unit_price"],
                "line_total": it["line_total"],
            })

    if kept_orders:
        await _bulk_upsert("silver_orders", [_clean_doc(r) for r in kept_orders])
    if flat_items:
        await _bulk_upsert("silver_order_items", [_clean_doc(r) for r in flat_items])

    checks: list[dict] = []
    odf = pd.DataFrame(kept_orders)
    if not odf.empty:
        checks.append(_quality_check(
            "silver_orders", odf, ["id", "customer_id", "order_date", "status", "total_amount"],
            odf["total_amount"].notna() & odf["customer_id"].notna(),
            odf["customer_id"].isin(customer_ids or set()), rejected=quarantined))
    else:
        checks.append(_quality_check("silver_orders", odf, ["id"], None, None, rejected=quarantined))
    idf = pd.DataFrame(flat_items)
    if not idf.empty:
        checks.append(_quality_check(
            "silver_order_items", idf, ["id", "order_id", "product_id", "quantity"],
            idf["quantity"] > 0, idf["product_id"].isin(product_ids or set())))

    return {"checks": checks, "quarantined": quarantined, "duplicates": dup_count,
            "orders_df": odf, "items_df": idf}


async def _silver_logistics(by_topic: dict[str, list[dict]], run_id: str, order_ids: set[str]) -> dict:
    checks: list[dict] = []
    quarantined = 0

    ship_rows = [dict(ev["payload"]) for ev in by_topic.get("shipments", [])]
    sdf = pd.DataFrame(ship_rows)
    if not sdf.empty:
        sdf = sdf.drop_duplicates(subset=["id"], keep="first")
        valid = sdf["id"].notna() & sdf["order_id"].isin(order_ids or set()) & sdf["transit_days"].notna()
        bad = sdf[~valid].to_dict("records")
        await _quarantine(bad, "shipments", "unresolvable_order_ref_or_bad_transit", run_id)
        quarantined += len(bad)
        good = sdf[valid].copy()
        good["on_time"] = good["on_time"].fillna(False).astype(bool)
        good["transit_days"] = pd.to_numeric(good["transit_days"], errors="coerce").fillna(1).astype(int)
        good["promised_days"] = pd.to_numeric(good["promised_days"], errors="coerce").fillna(5).astype(int)
        good["ship_date"] = pd.to_datetime(good["ship_date"], errors="coerce", utc=True)
        good = good[good["ship_date"].notna()]
        await _bulk_upsert("silver_shipments", [_clean_doc(r) for r in good.to_dict("records")])
        checks.append(_quality_check("silver_shipments", good, ["id", "order_id", "ship_date", "transit_days"],
                                     good["transit_days"] > 0, good["order_id"].isin(order_ids or set())))
    else:
        checks.append(_quality_check("silver_shipments", sdf, ["id"], None, None))

    pay_rows = [dict(ev["payload"]) for ev in by_topic.get("payments", [])]
    pdf = pd.DataFrame(pay_rows)
    if not pdf.empty:
        pdf = pdf.drop_duplicates(subset=["id"], keep="first")
        pdf["amount"] = pd.to_numeric(pdf["amount"], errors="coerce")
        valid = pdf["id"].notna() & pdf["order_id"].isin(order_ids or set()) & pdf["amount"].notna() & (pdf["amount"] >= 0)
        bad = pdf[~valid].to_dict("records")
        await _quarantine(bad, "payments", "bad_amount_or_unresolvable_order_ref", run_id)
        quarantined += len(bad)
        good = pdf[valid].copy()
        good["paid_at"] = pd.to_datetime(good["paid_at"], errors="coerce", utc=True)
        good = good[good["paid_at"].notna()]
        await _bulk_upsert("silver_payments", [_clean_doc(r) for r in good.to_dict("records")])
        checks.append(_quality_check("silver_payments", good, ["id", "order_id", "amount", "status"],
                                     good["amount"] >= 0, good["order_id"].isin(order_ids or set())))
    else:
        checks.append(_quality_check("silver_payments", pdf, ["id"], None, None))

    inc_rows = [dict(ev["payload"]) for ev in by_topic.get("incidents", [])]
    for inc in inc_rows:
        if not inc.get("id"):
            await _quarantine([inc], "incidents", "missing_incident_id", run_id)
            quarantined += 1
            continue
        inc["detected_at"] = _when(inc.get("detected_at"))
        if inc.get("resolved_at") is not None:
            inc["resolved_at"] = _when(inc.get("resolved_at"))
        await db.incidents.replace_one({"id": inc["id"]}, _clean_doc(inc), upsert=True)
    return {"checks": checks, "quarantined": quarantined, "incidents": len(inc_rows)}


# ---------------------------------------------------------------- gold
async def _gold(orders_df: pd.DataFrame, full: bool, touched_since: datetime | None = None) -> dict:
    """Recompute daily metrics for the affected horizon from real silver rows.

    The horizon starts at the earliest day touched by this batch — new orders, but
    also late-arriving shipments / customer sign-ups for older days (`touched_since`),
    otherwise those days would keep stale shipment and new-customer metrics."""
    state = await db.pipeline_state.find_one({"_id": "main"}) or {}
    prev_wm = state.get("gold_watermark_date")

    horizon: datetime | None = None
    if not full:
        if not orders_df.empty:
            horizon = orders_df["order_date"].min().to_pydatetime()
        if touched_since is not None:
            horizon = touched_since if horizon is None else min(horizon, touched_since)
        if prev_wm:
            prev_dt = datetime.fromisoformat(prev_wm).replace(tzinfo=timezone.utc) - timedelta(days=1)
            horizon = prev_dt if horizon is None else min(horizon, prev_dt)

    if horizon is not None:  # whole days only: a mid-day horizon would recompute that day from partial data
        horizon = horizon.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    query: dict[str, Any] = {} if (full or horizon is None) else {"order_date": {"$gte": horizon}}
    all_orders = await db.silver_orders.find(query).to_list(2_000_000)
    if not all_orders:
        return {"dates_written": 0}

    odf = pd.DataFrame([_clean_doc(r) for r in all_orders])
    odf["order_date"] = pd.to_datetime(odf["order_date"], utc=True)
    odf["day"] = odf["order_date"].dt.floor("D")

    billable = odf[~odf["status"].isin(["cancelled", "unknown"])]
    daily = billable.groupby("day").agg(
        revenue=("total_amount", "sum"),
        orders_completed=("id", "count"),
        units=("units", "sum"),
        active_customers=("customer_id", "nunique"),
    ).reset_index() if not billable.empty else pd.DataFrame(
        columns=["day", "revenue", "orders_completed", "units", "active_customers"])
    total_daily = odf.groupby("day").agg(orders_total=("id", "count")).reset_index()
    cancel_daily = odf[odf["status"] == "cancelled"].groupby("day").agg(orders_cancelled=("id", "count")).reset_index()
    return_daily = odf[odf["status"] == "returned"].groupby("day").agg(orders_returned=("id", "count")).reset_index()

    daily = (daily.merge(total_daily, on="day", how="outer")
                  .merge(cancel_daily, on="day", how="outer")
                  .merge(return_daily, on="day", how="outer")
                  .fillna({"revenue": 0.0, "orders_completed": 0, "units": 0,
                           "orders_total": 0, "orders_cancelled": 0, "orders_returned": 0,
                           "active_customers": 0}))
    daily["aov"] = np.where(daily["orders_completed"] > 0,
                            daily["revenue"] / daily["orders_completed"].replace(0, np.nan), 0.0)
    daily["cancellation_rate"] = np.where(daily["orders_total"] > 0,
                                          daily["orders_cancelled"] / daily["orders_total"], 0.0)

    region_map: dict[str, dict] = {}
    if not billable.empty:
        region_daily = billable.groupby(["day", "region"]).agg(
            revenue=("total_amount", "sum"), orders=("id", "count")).reset_index()
        for _, r in region_daily.iterrows():
            region_map.setdefault(str(r["day"].date()), {})[str(r["region"])] = {
                "revenue": round(float(r["revenue"]), 2), "orders": int(r["orders"])}

    cat_pipeline = [
        {"$lookup": {"from": "silver_products", "localField": "product_id", "foreignField": "id",
                     "as": "product"}},
        {"$unwind": "$product"},
        {"$group": {"_id": {"category": "$product.category"},  # one row per category: sum of all its products
                    "revenue": {"$sum": "$line_total"}}},
    ]
    cat_rows = await db.silver_order_items.aggregate(cat_pipeline).to_list(100_000)
    cat_total = {r["_id"]["category"]: round(float(r["revenue"]), 2) for r in cat_rows}

    ship_rows = await db.silver_shipments.find({}).to_list(2_000_000)
    on_time_map: dict[str, dict] = {}
    if ship_rows:
        sdf = pd.DataFrame([_clean_doc(r) for r in ship_rows])
        sdf["ship_date"] = pd.to_datetime(sdf["ship_date"], utc=True)
        sdf["day"] = sdf["ship_date"].dt.floor("D")
        ship_daily = sdf.groupby("day").agg(shipments=("id", "count"), on_time=("on_time", "mean"),
                                            avg_transit=("transit_days", "mean")).reset_index()
        for _, r in ship_daily.iterrows():
            on_time_map[str(r["day"].date())] = {"shipments": int(r["shipments"]),
                                                 "on_time_rate": round(float(r["on_time"]), 4),
                                                 "avg_transit_days": round(float(r["avg_transit"]), 2)}

    new_map: dict[str, int] = {}
    async for c in db.silver_customers.find({}, {"signup_date": 1}):
        sd = c.get("signup_date")
        if sd:
            key = str(pd.Timestamp(sd).date())
            new_map[key] = new_map.get(key, 0) + 1

    products = await db.silver_products.find({}, {"stock_level": 1, "unit_cost": 1, "reorder_point": 1}).to_list(100_000)
    inv_value = round(sum(float(p.get("stock_level", 0)) * float(p.get("unit_cost", 0)) for p in products), 2)
    low_stock = sum(1 for p in products if float(p.get("stock_level", 0)) < float(p.get("reorder_point", 1e12)))

    now = datetime.now(timezone.utc)
    written = 0
    max_day = daily["day"].max()
    for _, r in daily.iterrows():
        dstr = str(r["day"].date())
        doc = {
            "date": dstr,
            "revenue": round(float(r["revenue"]), 2),
            "orders_total": int(r["orders_total"]),
            "orders_completed": int(r["orders_completed"]),
            "orders_cancelled": int(r["orders_cancelled"]),
            "orders_returned": int(r["orders_returned"]),
            "units": int(r["units"]),
            "aov": round(float(r["aov"]) if not np.isnan(r["aov"]) else 0.0, 2),
            "cancellation_rate": round(float(r["cancellation_rate"]), 4),
            "active_customers": int(r["active_customers"]),
            "new_customers": int(new_map.get(dstr, 0)),
            "region_metrics": region_map.get(dstr, {}),
            "category_revenue": cat_total,
            "computed_at": now,
        }
        if r["day"] == max_day:
            doc["inventory_value"] = inv_value
            doc["low_stock_count"] = low_stock
        ship = on_time_map.get(dstr)
        if ship:
            doc["shipments"] = ship["shipments"]
            doc["on_time_rate"] = ship["on_time_rate"]
            doc["avg_transit_days"] = ship["avg_transit_days"]
        await db.gold_daily_metrics.replace_one({"date": dstr}, doc, upsert=True)
        written += 1

    top = await _gold_customer_360()
    sup = await _gold_supplier_scorecard()
    if max_day is not None and not pd.isna(max_day):
        await db.pipeline_state.update_one(
            {"_id": "main"},
            {"$set": {"gold_watermark_date": pd.Timestamp(max_day).to_pydatetime().date().isoformat()}},
            upsert=True)
    return {"dates_written": written, "customers_360": top, "suppliers_scored": sup}


async def _gold_customer_360(limit: int = 500) -> int:
    pipeline = [
        {"$match": {"status": {"$nin": ["cancelled", "unknown"]}}},
        {"$group": {"_id": "$customer_id", "orders": {"$sum": 1}, "revenue": {"$sum": "$total_amount"},
                    "last_order_date": {"$max": "$order_date"}, "region": {"$first": "$region"}}},
        {"$sort": {"revenue": -1}},
        {"$limit": limit},
    ]
    rows = await db.silver_orders.aggregate(pipeline).to_list(limit)
    cust_map = {c["id"]: c async for c in db.silver_customers.find({}, {"id": 1, "name": 1, "segment": 1, "region": 1})}
    docs = []
    for r in rows:
        c = cust_map.get(r["_id"], {})
        docs.append({
            "customer_id": r["_id"], "name": c.get("name", "unknown"), "segment": c.get("segment", "unknown"),
            "region": r.get("region") or c.get("region", "unknown"), "orders": int(r["orders"]),
            "revenue": round(float(r["revenue"]), 2), "last_order_date": _py(r["last_order_date"]),
        })
    # Rebuild the derived mart: upsert fresh rows, remove only stale derived keys.
    ops = [ReplaceOne({"customer_id": d["customer_id"]}, d, upsert=True) for d in docs]
    for i in range(0, len(ops), CHUNK):
        await db.gold_customer_360.bulk_write(ops[i:i + CHUNK], ordered=False)
    keep = [d["customer_id"] for d in docs]
    await db.gold_customer_360.delete_many({"customer_id": {"$nin": keep}})
    return len(docs)


async def _gold_supplier_scorecard() -> int:
    prods = await db.silver_products.find({}, {"id": 1, "supplier_id": 1}).to_list(100_000)
    prod_to_sup = {p["id"]: p.get("supplier_id") for p in prods}
    sups = {s["id"]: s for s in await db.silver_suppliers.find({}).to_list(10_000)}
    item_rows = await db.silver_order_items.find({}, {"order_id": 1, "product_id": 1}).to_list(2_000_000)
    order_to_sup: dict[str, str] = {}
    for it in item_rows:
        sup = prod_to_sup.get(it.get("product_id"))
        if sup:
            order_to_sup[it["order_id"]] = sup
    ship_rows = await db.silver_shipments.find({}).to_list(2_000_000)
    stats: dict[str, dict] = {}
    for s in ship_rows:
        sup = order_to_sup.get(s.get("order_id"))
        if not sup:
            continue
        st = stats.setdefault(sup, {"shipments": 0, "on_time": 0, "transit": 0.0})
        st["shipments"] += 1
        st["on_time"] += 1 if s.get("on_time") else 0
        st["transit"] += float(s.get("transit_days", 0))
    docs = []
    for sid, st in stats.items():
        s = sups.get(sid, {})
        docs.append({
            "id": sid, "name": s.get("name", "unknown"), "region": s.get("region", "unknown"),
            "category": s.get("category", "unknown"),
            "shipments": st["shipments"],
            "on_time_rate": round(st["on_time"] / st["shipments"], 4) if st["shipments"] else 0.0,
            "avg_transit_days": round(st["transit"] / st["shipments"], 2) if st["shipments"] else 0.0,
            "reliability_score": s.get("reliability_score", 0.0),
        })
    ops = [ReplaceOne({"id": d["id"]}, d, upsert=True) for d in docs]
    for i in range(0, len(ops), CHUNK):
        await db.gold_supplier_scorecard.bulk_write(ops[i:i + CHUNK], ordered=False)
    keep = [d["id"] for d in docs]
    await db.gold_supplier_scorecard.delete_many({"id": {"$nin": keep}})
    return len(docs)


# ---------------------------------------------------------------- pipeline run
_RUN_LOCK = asyncio.Lock()


async def has_pending_bronze() -> bool:
    state = await db.pipeline_state.find_one({"_id": "main"}) or {}
    wm = state.get("silver_watermark")
    query: dict[str, Any] = {"_id": {"$gt": ObjectId(wm)}} if wm else {}
    return await db.bronze_events.find_one(query, {"_id": 1}) is not None


async def run_pipeline(trigger: str = "manual", full: bool = False) -> dict:
    """Execute one Bronze→Silver→Gold pipeline run (serialized per process).

    DATAFORGE_PROCESSING_ENGINE selects the engine: `pandas` (this module) or
    `spark` (engine/spark_engine.py — same contract, same run document shape)."""
    async with _RUN_LOCK:
        if get_settings().processing_engine == "spark":
            from engine import spark_engine
            return await spark_engine.run_pipeline(trigger, full)
        return await _run_pipeline(trigger, full)


async def load_bronze_slice(full: bool) -> list[dict]:
    """Bronze rows not yet processed (everything when `full`)."""
    state = await db.pipeline_state.find_one({"_id": "main"}) or {}
    wm = state.get("silver_watermark")
    query: dict[str, Any] = {} if (full or not wm) else {"_id": {"$gt": ObjectId(wm)}}
    bronze_docs: list[dict] = []
    async for doc in db.bronze_events.find(query).sort("_id", 1):
        bronze_docs.append(doc)
        if len(bronze_docs) >= 2_000_000:
            break
    return bronze_docs


async def lake_land_bronze(bronze_docs: list[dict], run_id: str) -> dict:
    """Append Bronze rows not yet in the lake as one Parquet batch (batch id = run id).
    A separate lake watermark keeps full re-runs from landing the same events twice."""
    if not get_settings().lake_enabled:
        return {"enabled": False, "bronze_rows": 0}
    state = await db.pipeline_state.find_one({"_id": "main"}) or {}
    lake_wm = state.get("lake_bronze_watermark")
    if lake_wm:
        wm = ObjectId(lake_wm)
        bronze_docs = [d for d in bronze_docs if d["_id"] > wm]
    if not bronze_docs:
        return {"enabled": True, "bronze_rows": 0}
    try:
        res = await asyncio.to_thread(lake.append_bronze, bronze_docs, run_id)
        await db.pipeline_state.update_one(
            {"_id": "main"}, {"$set": {"lake_bronze_watermark": str(max(d["_id"] for d in bronze_docs))}}, upsert=True)
        return {"enabled": True, "bronze_rows": res.get("rows", 0), "batch_id": run_id}
    except Exception as exc:  # the lake is analytical: a write failure must not lose the serving run
        logger.exception("lake bronze landing failed")
        return {"enabled": True, "bronze_rows": 0, "error": str(exc)[:300]}


async def lake_export_serving() -> dict:
    if not get_settings().lake_enabled:
        return {}
    try:
        tables = await lake.export_from_mongo(db)
        return {"exported_tables": len(tables), "exported_rows": sum(t["rows"] for t in tables)}
    except Exception as exc:
        logger.exception("lake export failed")
        return {"export_error": str(exc)[:300]}


async def _run_pipeline(trigger: str, full: bool) -> dict:
    run_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc)
    run_doc: dict[str, Any] = {"id": run_id, "trigger": trigger, "mode": "full" if full else "incremental",
                               "status": "running", "started_at": started, "layers": {}, "quality": {}, "error": None}
    await db.pipeline_runs.insert_one(run_doc)
    try:
        bronze_docs = await load_bronze_slice(full)

        by_topic: dict[str, list[dict]] = {}
        for d in bronze_docs:
            by_topic.setdefault(d["topic"], []).append(d)

        if not bronze_docs and not full:
            # nothing new since the watermark: record a no-op, never a 0-quality run
            finished = datetime.now(timezone.utc)
            run_doc.update({"status": "noop", "finished_at": finished, "duration_ms": 0,
                            "layers": {"bronze": {"rows_landed": 0, "via_stream": 0, "by_topic": {}}},
                            "quality": {"checks": [], "overall_score": None}})
            await db.pipeline_runs.replace_one({"id": run_id}, run_doc, upsert=True)
            return run_doc

        bronze_stats = {"rows_landed": len(bronze_docs),
                        "via_stream": sum(1 for d in bronze_docs if d.get("via_stream")),
                        "by_topic": {k: len(v) for k, v in by_topic.items()}}
        run_doc["layers"]["bronze"] = bronze_stats
        run_doc["layers"]["lake"] = await lake_land_bronze(bronze_docs, run_id)

        dim_res = await _silver_dims(by_topic, run_id)
        # validate against ALL known products, not only those landed in this batch
        product_ids = dim_res["product_ids"] | {p["id"] async for p in db.silver_products.find({}, {"id": 1})}
        cust_ids = {c["id"] async for c in db.silver_customers.find({}, {"id": 1})}
        order_res = await _silver_orders(by_topic, run_id, cust_ids, product_ids)
        orders_df = order_res["orders_df"]
        order_ids = set(orders_df["id"]) if not orders_df.empty else set()
        # shipments/payments may arrive in a later batch than their order: resolve against silver too
        ref_ids = {ev["payload"].get("order_id") for t in ("shipments", "payments") for ev in by_topic.get(t, [])}
        ref_ids = {r for r in ref_ids if r} - order_ids
        if ref_ids:
            order_ids |= {o["id"] async for o in db.silver_orders.find({"id": {"$in": list(ref_ids)}}, {"id": 1})}
        logi_res = await _silver_logistics(by_topic, run_id, order_ids)

        run_doc["layers"]["silver"] = {
            "rows_written": int(len(orders_df)) + len(product_ids),
            "orders": int(len(orders_df)),
            "quarantined": dim_res["quarantined"] + order_res["quarantined"] + logi_res["quarantined"],
            "checks": dim_res["checks"] + order_res["checks"] + logi_res["checks"],
        }
        touched = [_when(ev["payload"].get(field)) for topic, field in (("shipments", "ship_date"), ("customers", "signup_date"))
                   for ev in by_topic.get(topic, [])]
        touched = [t for t in touched if t is not None]
        gold_res = await _gold(orders_df, full, min(touched) if touched else None)
        run_doc["layers"]["gold"] = {"dates_written": gold_res["dates_written"],
                                     "customers_360": gold_res.get("customers_360", 0),
                                     "suppliers_scored": gold_res.get("suppliers_scored", 0)}

        all_checks = run_doc["layers"]["silver"]["checks"]
        scored = [c for c in all_checks if c["rows"] > 0 or c.get("rejected", 0) > 0]
        overall = round(sum(c["overall_score"] for c in scored) / len(scored), 4) if scored else None
        run_doc["quality"] = {"checks": all_checks, "overall_score": overall}

        max_oid = max((d["_id"] for d in bronze_docs), default=None)
        await db.pipeline_state.update_one(
            {"_id": "main"},
            {"$set": {"silver_watermark": str(max_oid) if max_oid is not None else None}}, upsert=True)

        await _refresh_catalog()
        run_doc["layers"]["lake"].update(await lake_export_serving())
        finished = datetime.now(timezone.utc)
        run_doc.update({"status": "completed", "engine": "pandas", "finished_at": finished,
                        "duration_ms": int((finished - started).total_seconds() * 1000)})
        await db.pipeline_runs.replace_one({"id": run_id}, run_doc, upsert=True)
        await _audit("pipeline", f"Pipeline run ({trigger}, {run_doc['mode']}) completed: "
                                 f"{bronze_stats['rows_landed']} bronze rows, quality {overall}")
        return run_doc
    except Exception as exc:
        logger.exception("pipeline run failed")
        finished = datetime.now(timezone.utc)
        run_doc.update({"status": "failed", "finished_at": finished,
                        "duration_ms": int((finished - started).total_seconds() * 1000),
                        "error": str(exc)[:500]})
        await db.pipeline_runs.replace_one({"id": run_id}, run_doc, upsert=True)
        await _audit("pipeline", f"Pipeline run failed: {str(exc)[:200]}")
        raise


async def _refresh_catalog() -> None:
    now = datetime.now(timezone.utc)
    for name, schema in DATASET_SCHEMA.items():
        coll = db[name]
        row_count = await coll.estimated_document_count()
        layer = name.split("_")[0] if name.startswith(("bronze", "silver", "gold")) else "platform"
        entity = name.split("_", 1)[1] if "_" in name else name
        await db.datasets.update_one(
            {"id": name},
            {"$set": {"id": name, "name": name, "layer": layer, "entity": entity,
                      "schema_fields": schema, "row_count": row_count, "updated_at": now}},
            upsert=True)


async def catalog() -> list[dict]:
    return await db.datasets.find({}, {"_id": 0}).sort("layer", 1).to_list(100)


async def _audit(actor: str, detail: str) -> None:
    await db.audit_log.insert_one({
        "id": str(uuid.uuid4()), "at": datetime.now(timezone.utc),
        "actor": actor, "action": "pipeline_event", "target": "platform", "detail": detail,
    })
