"""Background runtime: stream consumer, continuous generation, scheduler,
digital-twin ticks, agent cycles and stale-run sweeping. Started/stopped by the
FastAPI lifespan; every loop is guarded and logs its own failures."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone

from lib.db import db
from engine import factory, medallion, ops, stream, twin

logger = logging.getLogger(__name__)

TASKS: list[asyncio.Task] = []


async def _consumer_loop() -> None:
    while True:
        moved = 0
        try:
            moved = await stream.drain()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("stream consumer cycle failed")
        await asyncio.sleep(0.05 if moved >= stream.BATCH else 1.0)  # keep pace under backlog


async def _factory_loop() -> None:
    cycles = 0
    while True:
        try:
            cfg = await factory.get_config()
            if (cfg.get("continuous") or {}).get("enabled"):
                await factory.produce_continuous_batch()
            cycles += 1
            if cycles % 6 == 0:  # ~60s: move stream → silver → gold when new bronze rows exist
                if await medallion.has_pending_bronze():
                    await medallion.run_pipeline(trigger="stream")
            await factory.maybe_run_schedule()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("factory loop cycle failed")
        await asyncio.sleep(10.0)


async def _twin_loop() -> None:
    while True:
        try:
            if await db.gold_daily_metrics.estimated_document_count() > 0:
                await twin.tick()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("twin loop cycle failed")
        await asyncio.sleep(15.0)


async def _agent_loop() -> None:
    while True:
        try:
            for d in ops.AGENT_DEFS:
                doc = await db.agents.find_one({"id": d["id"]}) or {}
                last = doc.get("last_run_at")
                due = last is None or (datetime.now(timezone.utc) - last).total_seconds() >= d["interval_seconds"]
                if due:
                    await ops.run_agent(d["id"], use_llm=False)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("agent loop cycle failed")
        await asyncio.sleep(30.0)


async def _sweeper_loop() -> None:
    while True:
        try:
            stale_cut = datetime.now(timezone.utc) - timedelta(minutes=45)
            await db.factory_runs.update_many(
                {"status": "running", "started_at": {"$lt": stale_cut}},
                {"$set": {"status": "failed", "error": "run exceeded 45 minutes — swept",
                          "finished_at": datetime.now(timezone.utc)}})
            stale_pipe = datetime.now(timezone.utc) - timedelta(minutes=30)
            await db.pipeline_runs.update_many(
                {"status": "running", "started_at": {"$lt": stale_pipe}},
                {"$set": {"status": "failed", "error": "pipeline exceeded 30 minutes — swept",
                          "finished_at": datetime.now(timezone.utc)}})
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("sweeper cycle failed")
        await asyncio.sleep(60.0)


async def start() -> None:
    await stream.ensure_capped()
    await stream.start()  # Kafka producer/consumer (no-op for the Mongo stream)
    await ops.ensure_agents()
    await factory.resume_queued_runs()
    TASKS.extend([
        asyncio.create_task(_consumer_loop()),
        asyncio.create_task(_factory_loop()),
        asyncio.create_task(_twin_loop()),
        asyncio.create_task(_agent_loop()),
        asyncio.create_task(_sweeper_loop()),
    ])
    logger.info("DATAFORGE runtime started (%d background loops)", len(TASKS))


async def stop() -> None:
    for t in TASKS:
        t.cancel()
    for t in TASKS:
        try:
            await t
        except (asyncio.CancelledError, Exception):
            pass
    TASKS.clear()
    await stream.stop()
    logger.info("DATAFORGE runtime stopped")
