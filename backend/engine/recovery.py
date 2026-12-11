"""Data recovery: repair quarantined records, reprocess them, verify the result.

A fault is only called recovered when the data says so:

1. TRACE    every open quarantine row → its original Bronze event (topic + entity id).
2. REPAIR   deterministic, auditable rules — each repair records what changed and why:
              • order with no / unknown customer  → customer taken from the order's payment
                                                    event (cross-source reconciliation), or
                                                    the customer now exists (late-arriving dimension)
              • line item with impossible quantity → quantity = line_total ÷ unit_price when
                                                    that is a positive whole number
              • line item with unknown product     → product now exists (late-arriving)
              • unparseable order date             → the event's own occurred_at timestamp
              • shipment / payment whose order was
                missing                            → retried once the order is in Silver
3. REPROCESS the repaired events go through the SAME Silver functions the pipeline
            uses (engine.medallion) — no shortcut writes. Gold is recomputed for the
            affected days and the lake snapshot is refreshed.
4. VERIFY   an integrity scan of Silver (orphans, non-positive quantities, totals that
            don't match their items, unresolved products) + per-row outcome checks.
            Rows that cannot be repaired go to the dead-letter state with the reason;
            late-arriving rows wait (pending_retry) and are retried automatically.

Quarantine row lifecycle: open → recovered | pending_retry → … | dead_letter
Fault lifecycle: injected → recovered | resolved_with_dead_letters | recovery_pending | recovery_failed
"""

from __future__ import annotations

import logging
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from lib.db import db
from engine import medallion, stream

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 3            # late-arriving references are retried this many recovery passes, then dead-lettered
OPEN_STATES = {"$in": [None, "open", "pending_retry"]}


# ------------------------------------------------------------------ helpers
async def _bronze_event(topic: str, entity_id: str) -> dict | None:
    if not entity_id:
        return None
    return await db.bronze_events.find_one({"topic": topic, "$or": [{"entity_id": entity_id}, {"payload.id": entity_id}]},
                                           sort=[("_id", -1)])


def _snippet(q: dict) -> dict:
    s = q.get("payload_snippet")
    return s if isinstance(s, dict) else {}


async def _payment_customer(order_id: str) -> str | None:
    """Customer id recorded by the payment system for this order (a second, independent source)."""
    async for ev in db.bronze_events.find({"topic": "payments", "payload.order_id": order_id}, {"payload.customer_id": 1}):
        cid = (ev.get("payload") or {}).get("customer_id")
        if cid:
            return cid
    return None


def repair_item(item: dict, product_ids: set[str]) -> tuple[dict | None, str]:
    """Pure: return (repaired item | None, explanation)."""
    it = dict(item)
    notes = []
    qty = medallion._num(it.get("quantity"))
    price = medallion._num(it.get("unit_price"))
    total = medallion._num(it.get("line_total"))
    if qty is None or qty <= 0:
        if price and total and price > 0 and total > 0:
            derived = total / price
            if abs(derived - round(derived)) < 0.01 and round(derived) >= 1:
                notes.append(f"quantity {it.get('quantity')!r} → {int(round(derived))} (line_total {total} ÷ unit_price {price})")
                it["quantity"] = int(round(derived))
            else:
                return None, f"quantity {it.get('quantity')!r} not derivable: line_total/unit_price = {derived:.3f} is not a whole number"
        else:
            return None, f"quantity {it.get('quantity')!r} and no consistent line_total/unit_price to derive it from"
    if product_ids and it.get("product_id") not in product_ids:
        return None, f"product {it.get('product_id')!r} does not exist in the catalog (yet)"
    return it, "; ".join(notes) or "reference now resolvable"


# ------------------------------------------------------------------ repair passes
async def _repair_orders(rows: list[dict], cust_ids: set[str], prod_ids: set[str]) -> dict:
    """Group order + item quarantine rows by order, rebuild each order event with repairs applied.
    Returns {order_id: {"event": repaired bronze-like event, "rows": [q ids], "notes": [...]}} and decisions."""
    by_order: dict[str, list[dict]] = defaultdict(list)
    for q in rows:
        if q["reason"] == "invalid_line_item_qty_or_product_ref":
            oid = _snippet(q).get("order_id")
        else:
            oid = q.get("entity_id")
        if oid:
            by_order[oid].append(q)
        else:
            by_order[f"__none__{q['id']}"].append(q)

    plans: dict[str, dict] = {}
    decisions: list[tuple[dict, str, str]] = []   # (quarantine row, new status, note)
    for oid, qrows in by_order.items():
        if oid.startswith("__none__"):
            decisions += [(q, "dead_letter", "no order id — cannot be traced or keyed") for q in qrows]
            continue
        ev = await _bronze_event("orders", oid)
        if ev is None:
            decisions += [(q, "dead_letter", "original Bronze event not found") for q in qrows]
            continue
        payload = dict(ev["payload"])
        notes: list[str] = []
        ok = True
        reasons = {q["reason"] for q in qrows}

        if "missing_or_unresolvable_customer_ref" in reasons:
            cid = payload.get("customer_id")
            if cid and cid in cust_ids:
                notes.append(f"customer {cid} now exists (late-arriving dimension)")
            else:
                pay_cid = await _payment_customer(oid)
                if pay_cid and pay_cid in cust_ids:
                    notes.append(f"customer_id {cid!r} → {pay_cid} (taken from the order's payment record)")
                    payload["customer_id"] = pay_cid
                else:
                    ok = False
                    why = ("customer missing and no payment record carries it" if not pay_cid
                           else f"payment's customer {pay_cid} is not in Silver yet")
                    state = "pending_retry" if cid or pay_cid else "dead_letter"
                    decisions += [(q, state, why) for q in qrows]

        if ok and "unparseable_order_date" in reasons and medallion._when(payload.get("order_date")) is None:
            when = ev.get("occurred_at")
            if when:
                notes.append(f"order_date {payload.get('order_date')!r} → event timestamp {when.isoformat()}")
                payload["order_date"] = when
            else:
                ok = False
                decisions += [(q, "dead_letter", "order date unparseable and event has no timestamp") for q in qrows]

        if ok:
            items_out, item_notes = [], {}
            for it in payload.get("items") or []:
                rep, note = repair_item(it, prod_ids)
                if rep is None:
                    item_notes[it.get("id")] = note
                    items_out.append(it)  # keep as-is: Silver will quarantine it again → tracked below
                else:
                    if note != "reference now resolvable" or it != rep:
                        notes.append(f"item {it.get('id')}: {note}")
                    items_out.append(rep)
            payload["items"] = items_out
            plans[oid] = {"event": {**ev, "payload": payload}, "rows": qrows, "notes": notes, "item_notes": item_notes}
    return {"plans": plans, "decisions": decisions}


async def _reprocess_orders(plans: dict, recovery_id: str) -> tuple[list[tuple[dict, str, str]], pd.DataFrame]:
    """Run repaired order events through the real Silver order rules, then classify each original row."""
    decisions: list[tuple[dict, str, str]] = []
    if not plans:
        return decisions, pd.DataFrame()
    cust_ids = set(await db.silver_customers.distinct("id"))
    prod_ids = set(await db.silver_products.distinct("id"))
    by_topic = {"orders": [p["event"] for p in plans.values()]}
    res = await medallion._silver_orders(by_topic, f"recovery:{recovery_id}", cust_ids, prod_ids)
    await db.quarantine.delete_many({"run_id": f"recovery:{recovery_id}"})   # originals keep the history
    # Outcome is read from Silver itself (not from re-quarantine side effects): an order / item
    # is recovered only if it now exists in the Silver tables after the real rules ran.
    oids = list(plans)
    orders_in_silver = set(await db.silver_orders.distinct("id", {"id": {"$in": oids}}))
    items_in_silver = set(await db.silver_order_items.distinct("id", {"order_id": {"$in": oids}}))

    for oid, plan in plans.items():
        in_silver = oid in orders_in_silver
        for q in plan["rows"]:
            if q["reason"] == "invalid_line_item_qty_or_product_ref":
                iid = q.get("entity_id")
                if in_silver and iid in items_in_silver:
                    decisions.append((q, "recovered", "; ".join(n for n in plan["notes"] if iid in n) or "item reprocessed"))
                else:
                    note = plan["item_notes"].get(iid) or "rejected again by Silver rules"
                    late = "does not exist in the catalog (yet)" in note   # the product may still arrive
                    decisions.append((q, "pending_retry" if late else "dead_letter", note))
            else:
                if in_silver:
                    decisions.append((q, "recovered", "; ".join(plan["notes"]) or "reprocessed"))
                else:
                    decisions.append((q, "pending_retry", "rejected again by Silver rules"))
        if in_silver and any(d[0] in plan["rows"] and d[1] == "recovered" for d in decisions):
            await db.silver_orders.update_one({"id": oid}, {"$addToSet": {"quality_flags": "recovered_by_playbook"},
                                                           "$set": {"recovery": {"id": recovery_id, "notes": plan["notes"][:10]}}})
    return decisions, res.get("orders_df", pd.DataFrame())


async def _repair_logistics(rows: list[dict], recovery_id: str) -> list[tuple[dict, str, str]]:
    """Shipments / payments whose order was missing: retry once the order is in Silver."""
    decisions: list[tuple[dict, str, str]] = []
    by_topic: dict[str, list[dict]] = {"shipments": [], "payments": []}
    tracked: list[tuple[dict, dict]] = []
    for q in rows:
        ev = await _bronze_event(q["topic"], q.get("entity_id"))
        if ev is None:
            decisions.append((q, "dead_letter", "original Bronze event not found"))
            continue
        p = ev["payload"]
        if q["topic"] == "payments":
            amt = medallion._num(p.get("amount"))
            if amt is None or amt < 0:
                decisions.append((q, "dead_letter", f"payment amount {p.get('amount')!r} is invalid and has no second source"))
                continue
        by_topic[q["topic"]].append(ev)
        tracked.append((q, p))
    if not tracked:
        return decisions
    order_ids = set(await db.silver_orders.distinct("id", {"id": {"$in": [p.get("order_id") for _, p in tracked]}}))
    await medallion._silver_logistics(by_topic, f"recovery:{recovery_id}", order_ids)
    await db.quarantine.delete_many({"run_id": f"recovery:{recovery_id}"})
    for q, p in tracked:
        coll = db.silver_shipments if q["topic"] == "shipments" else db.silver_payments
        if await coll.find_one({"id": p.get("id")}, {"_id": 1}):
            decisions.append((q, "recovered", f"order {p.get('order_id')} now in Silver — reprocessed"))
        elif p.get("order_id") not in order_ids:
            decisions.append((q, "pending_retry", f"order {p.get('order_id')} still not in Silver"))
        else:
            decisions.append((q, "dead_letter", "rejected again by Silver rules (bad transit days or date)"))
    return decisions


# ------------------------------------------------------------------ verification
async def integrity_scan(order_ids: list[str] | None = None) -> dict:
    """Independent check of Silver (all orders, or the given ones). Returns violations by rule."""
    q: dict[str, Any] = {"id": {"$in": order_ids}} if order_ids else {}
    orders = await db.silver_orders.find(q, {"_id": 0, "id": 1, "customer_id": 1, "total_amount": 1}).to_list(None)
    if not orders:
        return {"orders_checked": 0, "violations": {}, "passed": True}
    ids = [o["id"] for o in orders]
    cust = set(await db.silver_customers.distinct("id"))
    prod = set(await db.silver_products.distinct("id"))
    items = await db.silver_order_items.find({"order_id": {"$in": ids}},
                                             {"_id": 0, "order_id": 1, "product_id": 1, "quantity": 1, "line_total": 1}).to_list(None)
    sums: dict[str, float] = defaultdict(float)
    v = {"orphan_customer": 0, "non_positive_quantity": 0, "unknown_product": 0, "total_mismatch": 0}
    for it in items:
        sums[it["order_id"]] += float(it.get("line_total") or 0)
        if (it.get("quantity") or 0) <= 0:
            v["non_positive_quantity"] += 1
        if it.get("product_id") not in prod:
            v["unknown_product"] += 1
    for o in orders:
        if o.get("customer_id") not in cust:
            v["orphan_customer"] += 1
        if abs(float(o.get("total_amount") or 0) - round(sums.get(o["id"], 0.0), 2)) > 0.01:
            v["total_mismatch"] += 1
    return {"orders_checked": len(orders), "items_checked": len(items), "violations": v, "passed": not any(v.values())}


async def _verify_fault(fault: dict) -> dict:
    """Recompute a fault's status from its rows and the integrity of the recovered data."""
    if fault["kind"] == "event_flood":
        ov = await stream.stream_overview()
        lag = int(ov.get("consumer_lag") or 0)
        prefix = f"ev-flood-{fault['id'][:8]}-"
        landed = await db.bronze_events.count_documents({"event_id": {"$regex": f"^{prefix}"}})
        expected = int((fault.get("params") or {}).get("events", 3000))
        ok = lag == 0 and landed >= expected
        return {"status": "recovered" if ok else "recovery_pending",
                "evidence": {"consumer_lag": lag, "flood_events_landed": landed, "expected": expected}}

    prefix = f"FAULT-{fault['id'][:8]}-"
    rows = await db.quarantine.find({"$or": [{"entity_id": {"$regex": f"^{prefix}"}},
                                             {"payload_snippet.order_id": {"$regex": f"^{prefix}"}}]},
                                    {"_id": 0, "status": 1, "reason": 1}).to_list(None)
    counts: dict[str, int] = defaultdict(int)
    for r in rows:
        counts[r.get("status") or "open"] += 1
    fault_orders = await db.silver_orders.distinct("id", {"id": {"$regex": f"^{prefix}"}})
    scan = await integrity_scan(fault_orders) if fault_orders else {"orders_checked": 0, "violations": {}, "passed": True}
    unresolved = counts.get("open", 0) + counts.get("pending_retry", 0)
    if not rows and not fault_orders:
        status = "recovery_pending"          # the faulty events have not been processed yet
    elif not scan["passed"]:
        status = "recovery_failed"
    elif unresolved:
        status = "recovery_pending"
    elif counts.get("dead_letter"):
        status = "resolved_with_dead_letters"
    else:
        status = "recovered"
    return {"status": status, "evidence": {"quarantine_rows": dict(counts), "orders_in_silver": len(fault_orders),
                                           "integrity": scan}}


# ------------------------------------------------------------------ playbook
async def run_playbook(trigger: str = "manual") -> dict:
    """Process pending Bronze, repair + reprocess every open quarantine row, recompute Gold,
    verify, and set each fault's status from the evidence."""
    recovery_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc)
    # 0. drain the stream and process whatever is waiting, so faulty events have reached quarantine
    while await stream.drain(5000):
        pass
    pipe = await medallion.run_pipeline(trigger="recovery_preprocess")
    before = await db.quarantine.count_documents({"status": OPEN_STATES})
    scan_before = await integrity_scan()

    open_rows = await db.quarantine.find({"status": OPEN_STATES, "attempts": {"$not": {"$gte": MAX_ATTEMPTS}}}) \
        .sort("at", 1).to_list(20000)
    order_rows = [q for q in open_rows if q["topic"] == "orders"]
    logi_rows = [q for q in open_rows if q["topic"] in ("shipments", "payments")]
    other_rows = [q for q in open_rows if q["topic"] not in ("orders", "shipments", "payments")]

    cust_ids = set(await db.silver_customers.distinct("id"))
    prod_ids = set(await db.silver_products.distinct("id"))
    rep = await _repair_orders(order_rows, cust_ids, prod_ids)
    decisions = list(rep["decisions"])
    order_decisions, orders_df = await _reprocess_orders(rep["plans"], recovery_id)
    decisions += order_decisions
    decisions += await _repair_logistics(logi_rows, recovery_id)   # after orders: payments of repaired orders resolve now
    decisions += [(q, "dead_letter", "master/incident record without a usable id or name — no second source") for q in other_rows]

    now = datetime.now(timezone.utc)
    tally: dict[str, int] = defaultdict(int)
    for q, state, note in decisions:
        attempts = int(q.get("attempts") or 0) + 1
        if state == "pending_retry" and attempts >= MAX_ATTEMPTS:
            state, note = "dead_letter", f"{note} — gave up after {attempts} attempts"
        tally[state] += 1
        await db.quarantine.update_one({"id": q["id"]}, {
            "$set": {"status": state, "attempts": attempts, "last_attempt_at": now, "recovery_note": note[:400],
                     **({"recovered_at": now, "recovery_id": recovery_id} if state == "recovered" else {})}})

    # Gold for every day touched by repaired orders, plus late shipments; then catalog + lake
    gold = {}
    if not orders_df.empty:
        gold = await medallion._gold(orders_df, full=False)
        await medallion._gold_customer_360()
        await medallion._gold_supplier_scorecard()
    await medallion._refresh_catalog()
    lake = await medallion.lake_export_serving()

    after = await db.quarantine.count_documents({"status": OPEN_STATES})
    scan_after = await integrity_scan()
    fault_results = []
    for fault in await db.quality_faults.find({"status": {"$nin": ["recovered"]}}).to_list(50):
        verdict = await _verify_fault(fault)
        update = {"status": verdict["status"], "verification": verdict["evidence"], "verified_at": now,
                  "last_recovery_id": recovery_id}
        if verdict["status"] in ("recovered", "resolved_with_dead_letters"):
            update["recovered_at"] = now
        await db.quality_faults.update_one({"id": fault["id"]}, {"$set": update})
        fault_results.append({"fault_id": fault["id"], "kind": fault["kind"], **verdict})

    report = {
        "id": recovery_id, "trigger": trigger, "started_at": started,
        "duration_ms": int((datetime.now(timezone.utc) - started).total_seconds() * 1000),
        "preprocess_run": {"status": pipe.get("status"), "id": pipe.get("id")},
        "rows_attempted": len(decisions), "outcome": dict(tally),
        "open_quarantine_before": before, "open_quarantine_after": after,
        "integrity_before": scan_before, "integrity_after": scan_after,
        "gold_recomputed": gold, "lake": lake, "faults": fault_results,
        "examples": [{"entity_id": q.get("entity_id"), "reason": q["reason"], "outcome": s, "note": n[:200]}
                     for q, s, n in decisions[:12]],
    }
    await db.recovery_runs.insert_one(dict(report))
    await medallion._audit("recovery", f"Recovery {recovery_id[:8]} ({trigger}): {dict(tally)}; open quarantine "
                                       f"{before}→{after}; integrity {'passed' if scan_after['passed'] else 'FAILED'}")
    report.pop("_id", None)
    return report


async def retry_pending(trigger: str = "auto") -> dict | None:
    """Cheap automatic pass for late-arriving data: only runs when something is waiting."""
    if not await db.quarantine.count_documents({"status": "pending_retry"}):
        return None
    return await run_playbook(trigger=trigger)


async def list_runs(limit: int = 20) -> list[dict]:
    return await db.recovery_runs.find({}, {"_id": 0}).sort("started_at", -1).limit(limit).to_list(limit)


async def dead_letters(limit: int = 100) -> list[dict]:
    return await db.quarantine.find({"status": "dead_letter"}, {"_id": 0}).sort("last_attempt_at", -1).limit(limit).to_list(limit)
