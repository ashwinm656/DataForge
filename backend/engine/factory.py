"""Factory run lifecycle: create / execute / cancel generation runs, continuous
real-time mode and the schedule registry.

Bulk historical runs above the stream-safety threshold land directly in Bronze
via the batch connector (like a Spark batch read); everything else — continuous
and scheduled generation — flows through the Kafka-style event stream.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime, timedelta, timezone

from lib.db import db
from engine import medallion, stream
from engine.generator import SCENARIOS, EnterpriseGenerator, GenConfig

logger = logging.getLogger(__name__)

# Above this many events a historical run uses the direct-to-bronze batch path
# (the capped ring buffer cannot hold multi-million event replays).
STREAM_SAFE_MAX = 300_000
CANCEL_POLL = 2_000
PIPELINE_MAX_ATTEMPTS = 3
PIPELINE_RETRY_BASE_S = 5.0


async def get_config() -> dict:
    doc = await db.factory_configs.find_one({"_id": "active"})
    if not doc:
        cfg = GenConfig().to_dict()
        await db.factory_configs.update_one(
            {"_id": "active"},
            {"$set": {**cfg, "schedule": {"enabled": False, "interval_minutes": 720,
                                          "orders_per_run": 5000, "last_scheduled_at": None},
                      "continuous": {"enabled": False, "orders_per_minute": 24},
                      "updated_at": datetime.now(timezone.utc)}},
            upsert=True)
        doc = await db.factory_configs.find_one({"_id": "active"})
    doc.pop("_id", None)
    return doc


async def update_config(patch: dict) -> dict:
    cfg = GenConfig.from_dict({**(await get_config()), **(patch or {})})
    clean = cfg.to_dict()
    cur = await db.factory_configs.find_one({"_id": "active"}) or {}
    schedule = {**(cur.get("schedule") or {}), **(patch.get("schedule") or {})}
    continuous = {**(cur.get("continuous") or {}), **(patch.get("continuous") or {})}
    await db.factory_configs.update_one(
        {"_id": "active"},
        {"$set": {**clean, "schedule": schedule, "continuous": continuous,
                  "updated_at": datetime.now(timezone.utc)}},
        upsert=True)
    await medallion._audit("factory", f"Generation config updated (scenario={clean['scenario']}, orders={clean['num_orders']})")
    return await get_config()


async def create_run(kind: str, overrides: dict | None = None, trigger: str = "manual") -> dict:
    cfg = await get_config()
    merged = {k: v for k, v in cfg.items() if k in GenConfig.__dataclass_fields__}
    merged.update({k: v for k, v in (overrides or {}).items() if k in GenConfig.__dataclass_fields__})
    gen_cfg = GenConfig.from_dict(merged)
    run_id = str(uuid.uuid4())
    seed = gen_cfg.seed if kind != "continuous" else f"{gen_cfg.seed}-live-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"
    doc = {
        "id": run_id, "kind": kind, "trigger": trigger,
        "config": gen_cfg.to_dict(), "seed": seed,
        "status": "queued", "progress": {"stage": "queued", "events_done": 0, "events_total": 0},
        "stats": {}, "error": None,
        "created_at": datetime.now(timezone.utc), "started_at": None, "finished_at": None,
        "ingestion_path": None,
    }
    await db.factory_runs.insert_one(dict(doc))  # copy: keep _id out of the response
    return doc


async def _check_cancel(run_id: str) -> bool:
    doc = await db.factory_runs.find_one({"id": run_id}, {"cancel_requested": 1})
    return bool(doc and doc.get("cancel_requested"))


async def execute_run(run_id: str, auto_pipeline: bool = True) -> None:
    """Background worker for a queued run. Bulk path lands in bronze directly;
    small runs flow through the event stream."""
    started = datetime.now(timezone.utc)
    # atomic claim: exactly one worker (seed, API task or boot resume) executes a run
    run = await db.factory_runs.find_one_and_update(
        {"id": run_id, "status": "queued"},
        {"$set": {"status": "running", "started_at": started,
                  "progress": {"stage": "generating", "events_done": 0, "events_total": 0}}})
    if not run:
        return
    cfg = GenConfig.from_dict(run["config"])
    seed = run["seed"]
    try:
        cfg = GenConfig.from_dict(run["config"])
        cfg.seed = seed
        gen = EnterpriseGenerator(cfg)
        result = await asyncio.to_thread(gen.generate)  # CPU-bound: keep the event loop free
        events = result["events"]
        stats = result["stats"]
        await db.factory_runs.update_one({"id": run_id}, {"$set": {
            "progress": {"stage": "ingesting", "events_done": 0, "events_total": len(events)},
            "ingestion_path": "stream" if len(events) <= STREAM_SAFE_MAX else "bulk_direct"}})

        if len(events) <= STREAM_SAFE_MAX:
            # stream path: publish in batches so the consumer keeps pace
            done = 0
            for i in range(0, len(events), 4000):
                if await _check_cancel(run_id):
                    raise asyncio.CancelledError("cancelled by operator")
                await stream.publish_events(events[i:i + 4000])
                done += min(4000, len(events) - i)
                await db.factory_runs.update_one({"id": run_id}, {"$set": {
                    "progress": {"stage": "ingesting", "events_done": done, "events_total": len(events)}}})
                await asyncio.sleep(0.05)
        else:
            # bulk batch-connector path
            done = 0
            for i in range(0, len(events), 8000):
                if await _check_cancel(run_id):
                    raise asyncio.CancelledError("cancelled by operator")
                await medallion.ingest_bulk(events[i:i + 8000], run_id)
                done += min(8000, len(events) - i)
                await db.factory_runs.update_one({"id": run_id}, {"$set": {
                    "progress": {"stage": "ingesting", "events_done": done, "events_total": len(events)}}})

        finished = datetime.now(timezone.utc)
        await db.factory_runs.update_one({"id": run_id}, {"$set": {
            "status": "completed", "finished_at": finished,
            "duration_ms": int((finished - started).total_seconds() * 1000),
            "stats": stats,
            "progress": {"stage": "completed", "events_done": len(events), "events_total": len(events)}}})
        await medallion._audit("factory", f"Generation run {run['kind']} completed: {stats.get('events', 0)} events "
                                          f"(scenario={cfg.scenario}, seed={seed})")
        # auto-trigger the medallion run so data flows end-to-end
        if auto_pipeline:
            asyncio.create_task(_pipeline_after(run_id, full=len(events) > STREAM_SAFE_MAX))
    except asyncio.CancelledError:
        finished = datetime.now(timezone.utc)
        await db.factory_runs.update_one({"id": run_id}, {"$set": {
            "status": "cancelled", "finished_at": finished,
            "progress.stage": "cancelled"}})
    except Exception as exc:
        logger.exception("generation run %s failed", run_id)
        await db.factory_runs.update_one({"id": run_id}, {"$set": {
            "status": "failed", "error": str(exc)[:500], "finished_at": datetime.now(timezone.utc)}})


async def _pipeline_after(run_id: str, full: bool) -> None:
    # wait (bounded) for the consumer to land the stream tail, then process
    for _ in range(180):
        st = await db.stream_status.find_one({"_id": "stream"}) or {}
        if st.get("events_consumed", 0) >= st.get("events_total", 0):
            break
        await asyncio.sleep(1.0)
    # automated execution with retry + exponential backoff (5s, 10s, 20s)
    for attempt in range(1, PIPELINE_MAX_ATTEMPTS + 1):
        try:
            await run_pipeline_for_run(run_id, full)
            return
        except Exception as exc:
            logger.exception("post-generation pipeline attempt %s/%s failed", attempt, PIPELINE_MAX_ATTEMPTS)
            await db.factory_runs.update_one({"id": run_id}, {"$push": {"pipeline_attempts": {
                "attempt": attempt, "error": str(exc)[:300], "at": datetime.now(timezone.utc)}}})
            if attempt < PIPELINE_MAX_ATTEMPTS:
                await asyncio.sleep(PIPELINE_RETRY_BASE_S * 2 ** (attempt - 1))
    await medallion._audit("factory", f"Pipeline for run {run_id[:8]} failed after {PIPELINE_MAX_ATTEMPTS} attempts")


async def run_pipeline_for_run(run_id: str, full: bool) -> dict:
    return await medallion.run_pipeline(trigger="factory_run", full=full)


async def produce_continuous_batch() -> int:
    """Real-time heartbeat: small live batch published through the stream."""
    cfg = await get_config()
    opm = int((cfg.get("continuous") or {}).get("orders_per_minute", 24))
    if opm <= 0:
        return 0
    product_refs = await db.silver_products.find(
        {}, {"id": 1, "unit_price": 1, "unit_cost": 1}).sort("unit_price", -1).limit(300).to_list(300)
    scenario_key = cfg.get("scenario", "baseline")
    gen = EnterpriseGenerator(GenConfig(scenario=scenario_key, seed=f"{cfg.get('seed', '42')}-live-{uuid.uuid4().hex[:12]}"))  # unique per batch: no id collisions
    batch = gen.generate_live_batch(
        [{**p, "unit_price": float(p.get("unit_price", 10))} for p in product_refs],
        n_orders=max(2, min(120, opm // 2)))
    await stream.publish_events(batch["events"])
    await db.factory_runs.insert_one({
        "id": str(uuid.uuid4()), "kind": "continuous", "trigger": "continuous",
        "config": GenConfig(scenario=scenario_key, seed=cfg.get("seed", "42")).to_dict(),
        "seed": None, "status": "completed",
        "stats": batch["stats"], "error": None,
        "created_at": datetime.now(timezone.utc), "started_at": datetime.now(timezone.utc),
        "finished_at": datetime.now(timezone.utc), "ingestion_path": "stream",
        "progress": {"stage": "completed", "events_done": batch["stats"]["events"],
                     "events_total": batch["stats"]["events"]},
    })
    return batch["stats"]["events"]


async def maybe_run_schedule() -> None:
    """Scheduled generation: every interval_minutes, emit a fresh delta batch."""
    cfg = await get_config()
    sched = cfg.get("schedule") or {}
    if not sched.get("enabled"):
        return
    interval = max(5, int(sched.get("interval_minutes", 720)))
    last = sched.get("last_scheduled_at")
    now = datetime.now(timezone.utc)
    due = True
    if last:
        due = (now - last).total_seconds() >= interval * 60
    if not due:
        return
    await db.factory_configs.update_one(
        {"_id": "active"}, {"$set": {"schedule.last_scheduled_at": now}})
    orders = int(sched.get("orders_per_run", 5000))
    run = await create_run("scheduled", {"num_orders": orders,
                                         "window_days": 3,
                                         "seed": f"{cfg.get('seed','42')}-sched-{now.strftime('%Y%m%d%H%M')}"})
    await medallion._audit("factory", f"Scheduled generation triggered ({orders} orders)")
    asyncio.create_task(execute_run(run["id"]))


async def set_continuous(enabled: bool) -> dict:
    await db.factory_configs.update_one(
        {"_id": "active"},
        {"$set": {"continuous.enabled": bool(enabled), "updated_at": datetime.now(timezone.utc)}})
    await medallion._audit("factory", f"Continuous real-time generation {'enabled' if enabled else 'disabled'}")
    return await get_config()


async def cancel_run(run_id: str) -> dict:
    await db.factory_runs.update_one({"id": run_id, "status": {"$in": ["queued", "running"]}},
                                     {"$set": {"cancel_requested": True}})
    return await db.factory_runs.find_one({"id": run_id}, {"_id": 0}) or {}


async def resume_queued_runs() -> None:
    """On boot, re-execute runs that were queued when the process stopped."""
    queued = await db.factory_runs.find({"status": "queued"}).sort("created_at", 1).to_list(20)
    for run in queued:
        asyncio.create_task(execute_run(run["id"]))
