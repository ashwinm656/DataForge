"""DATAFORGE bootstrap seed — idempotent. Run: cd /app/backend && python seed.py

Creates the capped event stream, indexes, the active factory config, and (when
the platform is empty) one full historical generation run (~50k orders by
default), its medallion pipeline run, initial ML models, the knowledge graph
and the first digital-twin tick.
"""

import asyncio
import logging
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("seed")

from lib.db import db, client, ensure_indexes
from engine import factory, features, knowledge, medallion, ml, ops, stream, twin, warehouse


async def wait_for_stream_drain(timeout_s: int = 600) -> None:
    """Drain the stream into bronze in-process (works with or without the API running)."""
    for _ in range(timeout_s * 4):
        moved = await stream.drain(5000)
        if not moved:
            status = await db.stream_status.find_one({"_id": "stream"}) or {}
            if status.get("events_consumed", 0) >= status.get("events_total", 0):
                return
            await asyncio.sleep(0.25)
    log.warning("stream drain wait timed out; continuing")


async def main() -> None:
    log.info("ensuring indexes + capped event stream…")
    await ensure_indexes()
    await stream.ensure_capped()
    await ops.ensure_agents()
    cfg = await factory.get_config()
    if "--orders" in sys.argv:  # e.g. --orders 5000 (smaller seed for free MongoDB Atlas)
        n = int(sys.argv[sys.argv.index("--orders") + 1])
        await db.factory_configs.update_one({"_id": "active"}, {"$set": {"num_orders": n}})
        cfg = await factory.get_config()
    log.info("factory config: %s", cfg)

    if await db.factory_runs.count_documents({"kind": "historical", "status": "completed"}) == 0:
        log.info("seeding: creating historical generation run (~%s orders)…", cfg["num_orders"])
        run = await factory.create_run("historical", trigger="bootstrap")
        await factory.execute_run(run["id"], auto_pipeline=False)
        doc = await db.factory_runs.find_one({"id": run["id"]})
        log.info("generation run %s: %s %s", run["id"][:8], doc["status"], doc.get("stats"))
        if doc["status"] != "completed":
            raise SystemExit(f"generation failed: {doc.get('error')}")
        await wait_for_stream_drain()
        log.info("running medallion pipeline (full)…")
        pres = await medallion.run_pipeline(trigger="bootstrap", full=True)
        log.info("pipeline: %s quality=%s bronze=%s", pres["status"],
                 pres["quality"]["overall_score"], pres["layers"]["bronze"]["rows_landed"])
    else:
        log.info("factory already seeded (%s historical runs)", await db.factory_runs.count_documents({"kind": "historical"}))

    if await db.ml_models.count_documents({}) == 0:
        log.info("training initial ML models…")
        for task in ("revenue_forecast", "order_value_regressor", "cancellation_classifier",
                     "customer_segmenter", "order_anomaly_detector"):
            try:
                m = await ml.train_task(task)
                log.info("  ✓ %s %s", m["name"], m["metrics"])
            except Exception as exc:
                log.warning("  ✗ %s failed: %s", task, str(exc)[:200])

    g = await knowledge.rebuild()
    log.info("knowledge graph rebuilt: %s nodes / %s edges", g["nodes"], g["edges"])

    try:
        fs = await features.build_all()
        log.info("feature store: %s", [(f["name"], f["rows"]) for f in fs["feature_sets"]])
    except Exception as exc:
        log.warning("feature build skipped: %s", exc)
    if warehouse.enabled():
        try:
            res = await warehouse.load_from_lake(db, trigger="bootstrap")
            log.info("warehouse loaded: %s", res["rows"])
        except Exception as exc:
            log.warning("warehouse load skipped: %s", exc)

    t = await twin.tick()
    log.info("digital twin tick %s", t["tick"] if t else "(no data yet)")

    if "--with-ml" in sys.argv:
        from engine import mlops
        for task in mlops.TASKS:
            try:
                res = await mlops.run_experiment(task, trigger="bootstrap")
                log.info("  MLflow %s: champion %s (%s=%.4f), promoted=%s", task, res["champion"],
                         res["primary_metric"], res["champion_metric"], res["promoted"])
            except Exception as exc:
                log.warning("  experiment %s failed: %s", task, str(exc)[:200])
    log.info("seed complete.%s", "" if "--with-ml" in sys.argv else
             " Add --with-ml to also run the MLflow model comparison (or use the MLOps page).")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    finally:
        client.close()
