"""Governance & operations API: fault injection (real dirty data / stream floods),
incidents, audit trail and the data catalog with lineage."""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException

from lib.db import db
from engine import stream
from clerk_auth import require_user
from models.dataforge import FaultCreate

router = APIRouter( tags=["governance"])


@router.post("/ops/faults")
async def inject_fault(req: FaultCreate, user: dict = Depends(require_user)):
    """Inject a REAL fault: a dirty batch (malformed events that will fail quality
    gates downstream) or a stream flood (consumer lag pressure). Nothing is mocked —
    the fault lands in the event stream and propagates through the pipelines."""
    now = datetime.now(timezone.utc)
    fault_id = str(uuid.uuid4())

    if req.kind == "dirty_batch":
        customer_ids = [c["id"] async for c in db.silver_customers.find({}, {"id": 1}).limit(50)]
        product_ids = [p["id"] async for p in db.silver_products.find({}, {"id": 1}).limit(50)]
        if not customer_ids or not product_ids:
            raise HTTPException(status_code=422, detail="no silver customers/products to corrupt against")
        rng = random.Random(fault_id)
        n = int(req.params.get("rows", 120))
        events = []
        for i in range(n):
            oid = f"FAULT-{fault_id[:8]}-{i}"
            defect = rng.choice(["null_customer", "negative_qty", "bad_total", "unknown_product"])
            payload: dict = {
                "id": oid,
                "customer_id": None if defect == "null_customer" else rng.choice(customer_ids),
                "order_date": now, "status": "placed", "channel": "web", "region": "North America",
                "currency": "USD", "item_count": 1, "units": 1, "discount_rate": 0,
                "items": [{
                    "id": f"{oid}-item", "product_id": "PRD-UNKNOWN-9999" if defect == "unknown_product"
                    else rng.choice(product_ids),
                    "quantity": -5 if defect == "negative_qty" else 1,
                    "unit_price": 19.99, "line_total": 19.99,
                }],
            }
            if defect == "bad_total":
                payload["total_amount"] = "CORRUPTED"
            else:
                payload["total_amount"] = 19.99
            events.append({"id": f"ev-{oid}", "topic": "orders", "type": "order_created",
                           "entity_id": oid, "payload": payload, "occurred_at": now, "seed": "fault"})
            # The payment service records the order independently (~75% of orders are paid at once).
            # Its customer id is the true one even when the order event lost it — a second source
            # the recovery playbook can reconcile against.
            if rng.random() < 0.75:
                true_customer = payload["customer_id"] or rng.choice(customer_ids)
                pay = {"id": f"PAY-{oid}", "order_id": oid, "customer_id": true_customer, "amount": 19.99,
                       "method": "card", "status": "captured", "paid_at": now, "attempt": 1}
                events.append({"id": f"ev-PAY-{oid}", "topic": "payments", "type": "payment_captured",
                               "entity_id": pay["id"], "payload": pay, "occurred_at": now, "seed": "fault"})
        await stream.publish_events(events)
        detail = (f"{n} malformed order events (+ their payment events) published to the stream "
                  "(defects: null customer, negative quantity, corrupted total, unknown product)")
    elif req.kind == "event_flood":
        n = int(req.params.get("events", 3000))
        events = [{"id": f"ev-flood-{fault_id[:8]}-{i}", "topic": "telemetry", "type": "heartbeat",
                   "entity_id": f"t-{i}", "payload": {"cpu": round(random.random(), 3), "mem": round(random.random(), 3)},
                   "occurred_at": now, "seed": "flood"} for i in range(n)]
        await stream.publish_events(events)
        detail = f"{n} telemetry events flooded into the stream (consumer lag pressure)"
    else:
        raise HTTPException(status_code=422, detail="kind must be dirty_batch or event_flood")

    doc = {"id": fault_id, "kind": req.kind, "target_layer": req.target_layer,
           "params": req.params, "status": "injected", "detail": detail,
           "injected_by": user["user_id"][:16], "injected_at": now, "recovered_at": None}
    await db.quality_faults.insert_one(doc)
    await db.audit_log.insert_one({
        "id": str(uuid.uuid4()), "at": now, "actor": f"operator:{user['user_id'][:12]}",
        "action": "fault_injected", "target": req.kind, "detail": detail,
    })
    doc.pop("_id", None)
    return doc


@router.get("/ops/faults")
async def faults(limit: int = 30):
    rows = await db.quality_faults.find({}).sort("injected_at", -1).limit(min(60, limit)).to_list(60)
    return [{k: f.get(k) for k in ("id", "kind", "target_layer", "params", "status", "detail",
                                   "injected_by", "injected_at", "recovered_at")} for f in rows]


@router.get("/governance/incidents")
async def incidents(limit: int = 50):
    rows = await db.incidents.find({}).sort("detected_at", -1).limit(min(100, limit)).to_list(100)
    return [{k: i.get(k) for k in ("id", "kind", "severity", "title", "detail", "entity_type",
                                   "entity_id", "status", "detected_at", "resolved_at")} for i in rows]


@router.get("/governance/audit")
async def audit(limit: int = 80):
    rows = await db.audit_log.find({}).sort("at", -1).limit(min(200, limit)).to_list(200)
    return [{k: a.get(k) for k in ("id", "at", "actor", "action", "target", "detail")} for a in rows]


@router.get("/governance/catalog")
async def catalog():
    from engine.knowledge import LINEAGE
    datasets = await db.datasets.find({}, {"_id": 0}).sort("layer", 1).to_list(100)
    return {"datasets": datasets, "lineage": [{"source": s, "target": t} for s, t in LINEAGE]}
