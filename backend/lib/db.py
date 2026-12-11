"""Shared Mongo handle — import `client`/`db` from here (server.py, routers, seed.py)."""

import logging
import os
from pathlib import Path

from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ASCENDING, DESCENDING, IndexModel

load_dotenv(Path(__file__).parent.parent / ".env")

mongo_url = os.environ["MONGO_URL"]
if mongo_url.startswith("mongomock://"):
    # In-memory Mongo for unit/integration tests and CI jobs without a mongod.
    from mongomock_motor import AsyncMongoMockClient

    from lib import _mongomock_compat

    _mongomock_compat.apply()
    client = AsyncMongoMockClient(tz_aware=True)
else:
    client = AsyncIOMotorClient(mongo_url, tz_aware=True)  # every datetime read back is aware UTC
db = client[os.environ["DB_NAME"]]

logger = logging.getLogger(__name__)

ASC, DESC = ASCENDING, DESCENDING
UNIQ_ID = IndexModel([("id", ASC)], name="id", unique=True)

# One entry per collection: every field a route filters, sorts, or dedupes on. Applied by ensure_indexes() at startup.
INDEXES: dict[str, list[IndexModel]] = {
    "status_checks": [IndexModel([("timestamp", DESC)], name="timestamp_desc")],
    # --- synthetic data factory ---
    "factory_configs": [IndexModel([("updated_at", DESC)], name="updated_desc")],
    "factory_runs": [
        UNIQ_ID,
        IndexModel([("status", ASC), ("created_at", DESC)], name="status_created"),
    ],
    # event_stream is capped: consumer walks natural _id order, no extra indexes (keeps inserts fast).
    "bronze_events": [
        IndexModel([("topic", ASC), ("_id", ASC)], name="topic_id"),
        IndexModel([("event_id", ASC)], name="event_id", unique=True),
    ],
    # --- silver layer ---
    "silver_customers": [UNIQ_ID, IndexModel([("segment", ASC), ("region", ASC)], name="segment_region")],
    "silver_products": [UNIQ_ID, IndexModel([("supplier_id", ASC)], name="supplier_id")],
    "silver_suppliers": [UNIQ_ID],
    "silver_orders": [
        UNIQ_ID,
        IndexModel([("order_date", DESC)], name="order_date_desc"),
        IndexModel([("customer_id", ASC), ("order_date", DESC)], name="customer_date"),
        IndexModel([("status", ASC)], name="status"),
    ],
    "silver_order_items": [
        UNIQ_ID,
        IndexModel([("order_id", ASC)], name="order_id"),
        IndexModel([("product_id", ASC)], name="product_id"),
    ],
    "silver_shipments": [
        UNIQ_ID,
        IndexModel([("order_id", ASC)], name="order_id"),
        IndexModel([("ship_date", DESC)], name="ship_date_desc"),
    ],
    "silver_payments": [UNIQ_ID, IndexModel([("order_id", ASC)], name="order_id")],
    "quarantine": [IndexModel([("run_id", ASC)], name="run_id"), IndexModel([("at", DESC)], name="at_desc")],
    # --- gold layer ---
    "gold_daily_metrics": [IndexModel([("date", ASC)], name="date", unique=True)],
    "gold_customer_360": [IndexModel([("revenue", DESC)], name="revenue_desc")],
    "gold_supplier_scorecard": [UNIQ_ID],
    # --- platform state ---
    "pipeline_state": [],
    "pipeline_runs": [
        UNIQ_ID,
        IndexModel([("started_at", DESC)], name="started_desc"),
        IndexModel([("status", ASC)], name="status"),
    ],
    "datasets": [UNIQ_ID, IndexModel([("layer", ASC)], name="layer")],
    "incidents": [IndexModel([("status", ASC), ("detected_at", DESC)], name="status_detected")],
    "anomalies": [
        IndexModel([("status", ASC), ("detected_at", DESC)], name="status_detected"),
        IndexModel([("metric", ASC), ("date", ASC)], name="metric_date"),
    ],
    "investigations": [
        IndexModel([("created_at", DESC)], name="created_desc"),
        IndexModel([("anomaly_id", ASC)], name="anomaly_id"),
    ],
    # --- digital twin ---
    "twin_ticks": [IndexModel([("tick", DESC)], name="tick_desc")],
    "twin_events": [IndexModel([("at", DESC)], name="at_desc")],
    # --- simulator / ml lab ---
    "simulations": [IndexModel([("created_at", DESC)], name="created_desc")],
    "ml_models": [UNIQ_ID, IndexModel([("task", ASC), ("created_at", DESC)], name="task_created")],
    "ml_drift": [IndexModel([("model_id", ASC), ("at", DESC)], name="model_at")],
    # --- knowledge graph ---
    "graph_nodes": [UNIQ_ID, IndexModel([("type", ASC)], name="type")],
    "graph_edges": [IndexModel([("source", ASC), ("target", ASC)], name="source_target")],
    # --- dataops agents / governance ---
    "agents": [UNIQ_ID],
    "agent_runs": [IndexModel([("agent_id", ASC), ("at", DESC)], name="agent_at")],
    "agent_actions": [
        IndexModel([("status", ASC), ("proposed_at", DESC)], name="status_proposed"),
        IndexModel([("agent_id", ASC)], name="agent_id"),
    ],
    "audit_log": [IndexModel([("at", DESC)], name="at_desc")],
    "quality_faults": [IndexModel([("injected_at", DESC)], name="injected_desc")],
}


async def ensure_indexes() -> None:
    for collection, models in INDEXES.items():
        for model in models:  # one at a time so a bad spec skips only itself
            try:
                await db[collection].create_indexes([model])
            except Exception as exc:  # never block boot on an index; the log line names what to fix
                logger.error("ensure_indexes(%s.%s): %s", collection, model.document["name"], exc)
