"""Spark processing engine (DATAFORGE_PROCESSING_ENGINE=spark).

Run contract identical to the pandas engine (`medallion.run_pipeline`):
same `pipeline_runs` document, same quality checks, same serving collections.

    Mongo bronze_events (hot landing from Kafka / the stream)
        │  1. land new events in the lake as one Bronze batch (Parquet)
        ▼
    lake/bronze ──2. Spark job (spark_jobs/medallion_job.py)──► lake/silver, lake/gold (Parquet, Spark SQL)
        │
        └─3. publish this run's Silver rows + the Gold marts to Mongo (serving layer for the app)

Spark runs in a worker thread (local[*] or SPARK_MASTER_URL) so the event loop stays free.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd
from bson import ObjectId
from pymongo import ReplaceOne

from lib.db import db
from lib.settings import get_settings
from engine import lake, medallion

logger = logging.getLogger(__name__)

QUARANTINE_PUBLISH_CAP = 20_000
SILVER_COLLECTIONS = {
    "customers": "silver_customers", "suppliers": "silver_suppliers", "products": "silver_products",
    "orders": "silver_orders", "order_items": "silver_order_items",
    "shipments": "silver_shipments", "payments": "silver_payments",
}


def _spark():
    from spark_jobs.session import get_spark

    s = get_settings()
    return get_spark(master=s.spark_master, driver_memory=s.spark_driver_memory,
                     shuffle_partitions=s.spark_shuffle_partitions)


def _value(v: Any) -> Any:
    """Arrow/pandas value → BSON-safe Python."""
    if v is None or v is pd.NaT or v is pd.NA:  # NaT is a datetime subclass: check before datetime
        return None
    if isinstance(v, np.ndarray):
        return [_value(x) for x in v.tolist()]
    if isinstance(v, (list, tuple)):
        if v and all(isinstance(x, tuple) and len(x) == 2 for x in v):  # Arrow map → list of pairs
            return {str(k): _value(val) for k, val in v}
        return [_value(x) for x in v]
    if isinstance(v, dict):
        return {str(k): _value(val) for k, val in v.items()}
    if isinstance(v, pd.Timestamp):
        if pd.isna(v):
            return None
        ts = v.to_pydatetime()
        return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    if isinstance(v, np.bool_):
        return bool(v)
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, (np.floating, float)):
        f = float(v)
        return None if np.isnan(f) else f
    if v is pd.NA or v is pd.NaT:
        return None
    return v


def records(pdf: pd.DataFrame | None, drop: tuple[str, ...] = ("ingested_at", "seq", "batch_id")) -> list[dict]:
    if pdf is None or pdf.empty:
        return []
    cols = [c for c in pdf.columns if c not in drop]
    return [{c: _value(row[c]) for c in cols} for row in pdf[cols].to_dict("records")]


def _execute(base: str, batch_ids: list[str] | None, full: bool, run_id: str) -> dict:
    """Blocking part (worker thread): run the Spark job and collect what Mongo needs."""
    from spark_jobs.medallion_job import run_medallion

    spark = _spark()
    res = run_medallion(spark, base, batch_ids, full, run_id)
    if res.get("status") != "completed":
        return res
    frames = res.pop("frames")
    out: dict[str, Any] = {k: records(frames[k].toPandas()) for k in SILVER_COLLECTIONS}
    out["incidents"] = records(frames["incidents"].toPandas())
    q = frames.get("quarantine")
    out["quarantine"] = records(q.limit(QUARANTINE_PUBLISH_CAP).toPandas()) if q is not None else []
    out["gold"] = {name: records(spark.read.parquet(path).toPandas()) for name, path in res["gold_paths"].items()}
    res["published"] = out
    return res


async def _land_new_bronze(run_id: str) -> tuple[int, int, str | None]:
    """Land Mongo Bronze rows newer than the lake watermark as one Parquet batch."""
    state = await db.pipeline_state.find_one({"_id": "main"}) or {}
    lake_wm = state.get("lake_bronze_watermark")
    query: dict[str, Any] = {"_id": {"$gt": ObjectId(lake_wm)}} if lake_wm else {}
    docs = await db.bronze_events.find(query).sort("_id", 1).to_list(None)
    if not docs:
        return 0, 0, None
    await asyncio.to_thread(lake.append_bronze, docs, run_id)
    max_id = str(max(d["_id"] for d in docs))
    await db.pipeline_state.update_one({"_id": "main"}, {"$set": {"lake_bronze_watermark": max_id}}, upsert=True)
    return len(docs), sum(1 for d in docs if d.get("via_stream")), max_id


async def _publish(pub: dict, run_id: str) -> dict:
    """Write this run's Silver rows and the Gold marts to the Mongo serving collections."""
    for table, coll in SILVER_COLLECTIONS.items():
        await medallion._bulk_upsert(coll, pub[table])
    for inc in pub["incidents"]:
        await db.incidents.replace_one({"id": inc["id"]}, inc, upsert=True)
    if pub["quarantine"]:
        docs = []
        for q in pub["quarantine"]:
            snippet = q.get("payload_snippet")
            try:
                snippet = json.loads(snippet) if isinstance(snippet, str) else snippet
            except ValueError:
                pass
            docs.append({**q, "id": str(uuid.uuid4()), "payload_snippet": snippet})
        for i in range(0, len(docs), 2000):
            await db.quarantine.insert_many(docs[i:i + 2000], ordered=False)

    now = datetime.now(timezone.utc)
    daily = pub["gold"].get("daily_metrics", [])
    ops = []
    for d in daily:
        cat = d.get("category_revenue")
        d["category_revenue"] = json.loads(cat) if isinstance(cat, str) else (cat or {})
        d["region_metrics"] = d.get("region_metrics") or {}
        for k in ("inventory_value", "low_stock_count", "shipments", "on_time_rate", "avg_transit_days"):
            if d.get(k) is None:
                d.pop(k, None)
        d["computed_at"] = now
        ops.append(ReplaceOne({"date": d["date"]}, d, upsert=True))
    for i in range(0, len(ops), 2000):
        await db.gold_daily_metrics.bulk_write(ops[i:i + 2000], ordered=False)

    c360 = pub["gold"].get("customer_360", [])
    if c360:
        await db.gold_customer_360.bulk_write([ReplaceOne({"customer_id": d["customer_id"]}, d, upsert=True) for d in c360],
                                              ordered=False)
        await db.gold_customer_360.delete_many({"customer_id": {"$nin": [d["customer_id"] for d in c360]}})
    sup = pub["gold"].get("supplier_scorecard", [])
    if sup:
        await db.gold_supplier_scorecard.bulk_write([ReplaceOne({"id": d["id"]}, d, upsert=True) for d in sup],
                                                    ordered=False)
        await db.gold_supplier_scorecard.delete_many({"id": {"$nin": [d["id"] for d in sup]}})
    if daily:
        await db.pipeline_state.update_one({"_id": "main"}, {"$set": {"gold_watermark_date": max(d["date"] for d in daily)}},
                                           upsert=True)
    return {"dates_written": len(daily), "customers_360": len(c360), "suppliers_scored": len(sup)}


async def run_pipeline(trigger: str = "manual", full: bool = False) -> dict:
    """Called by medallion.run_pipeline (which holds the per-process run lock)."""
    s = get_settings()
    if not s.lake_enabled:
        raise RuntimeError("the Spark engine needs the Parquet lake (DATAFORGE_LAKE_ENABLED=true)")
    run_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc)
    run_doc: dict[str, Any] = {"id": run_id, "trigger": trigger, "mode": "full" if full else "incremental",
                               "engine": "spark", "status": "running", "started_at": started, "layers": {},
                               "quality": {}, "error": None}
    await db.pipeline_runs.insert_one(dict(run_doc))
    try:
        landed, via_stream, max_id = await _land_new_bronze(run_id)
        state = await db.pipeline_state.find_one({"_id": "main"}) or {}
        processed = set(state.get("spark_processed_batches") or [])
        all_batches = await asyncio.to_thread(lake.bronze_batches)
        pending = [b for b in all_batches if b not in processed]
        if not pending and not full:
            finished = datetime.now(timezone.utc)
            run_doc.update({"status": "noop", "finished_at": finished, "duration_ms": 0,
                            "layers": {"bronze": {"rows_landed": 0, "via_stream": 0, "by_topic": {}}},
                            "quality": {"checks": [], "overall_score": None}})
            await db.pipeline_runs.replace_one({"id": run_id}, run_doc, upsert=True)
            return run_doc

        res = await asyncio.to_thread(_execute, s.lake_uri.removeprefix("file://"), pending, full, run_id)
        if res.get("status") != "completed":
            raise RuntimeError(f"spark job returned {res.get('status')}: {res.get('reason')}")
        gold = await _publish(res.pop("published"), run_id)

        checks = res["checks"]
        scored = [c for c in checks if c["rows"] > 0 or c.get("rejected", 0) > 0]
        overall = round(sum(c["overall_score"] for c in scored) / len(scored), 4) if scored else None
        run_doc["layers"] = {
            "bronze": {"rows_landed": res["bronze_rows"], "via_stream": via_stream, "by_topic": res["bronze_by_topic"]},
            "silver": {"rows_written": int(sum(res["silver_rows"].values())), "orders": res["orders"],
                       "quarantined": res["quarantined"], "duplicates": res["duplicates"], "checks": checks},
            "gold": gold,
            "lake": {"enabled": True, "bronze_rows": landed, "batches_processed": len(pending) if not full else len(all_batches),
                     "silver_rows": res["silver_rows"], "gold_rows": res["gold_rows"]},
        }
        run_doc["quality"] = {"checks": checks, "overall_score": overall}
        update: dict[str, Any] = {"spark_processed_batches": sorted(processed | set(all_batches))}
        if max_id:  # only what was landed AND processed — rows arriving meanwhile stay pending
            update["silver_watermark"] = max_id
        await db.pipeline_state.update_one({"_id": "main"}, {"$set": update}, upsert=True)
        await medallion._refresh_catalog()
        finished = datetime.now(timezone.utc)
        run_doc.update({"status": "completed", "finished_at": finished,
                        "duration_ms": int((finished - started).total_seconds() * 1000)})
        await db.pipeline_runs.replace_one({"id": run_id}, run_doc, upsert=True)
        await medallion._audit("pipeline", f"Spark pipeline run ({trigger}, {run_doc['mode']}) completed: "
                                           f"{res['bronze_rows']} bronze rows, quality {overall}")
        return run_doc
    except Exception as exc:
        logger.exception("spark pipeline run failed")
        finished = datetime.now(timezone.utc)
        run_doc.update({"status": "failed", "finished_at": finished,
                        "duration_ms": int((finished - started).total_seconds() * 1000), "error": str(exc)[:500]})
        await db.pipeline_runs.replace_one({"id": run_id}, run_doc, upsert=True)
        await medallion._audit("pipeline", f"Spark pipeline run failed: {str(exc)[:200]}")
        raise


async def spark_status() -> dict:
    from spark_jobs import session

    sess = session._SESSION
    if sess is None:
        return {"active": False, "engine_selected": get_settings().processing_engine == "spark"}
    sc = sess.sparkContext
    return {"active": True, "engine_selected": get_settings().processing_engine == "spark",
            "version": sess.version, "master": sc.master, "app_id": sc.applicationId,
            "default_parallelism": sc.defaultParallelism}
