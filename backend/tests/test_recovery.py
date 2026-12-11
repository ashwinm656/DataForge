"""Recovery is real: injected defects are repaired, reprocessed through the Silver rules,
reflected in Gold, verified by an integrity scan — and unrecoverable rows are dead-lettered."""

import pytest

from lib.dates import today_iso

pytestmark = pytest.mark.usefixtures("seeded_platform")


def test_quantity_is_derived_only_when_consistent():
    from engine.recovery import repair_item

    fixed, note = repair_item({"id": "i", "product_id": "p", "quantity": -5, "unit_price": 19.99, "line_total": 19.99}, {"p"})
    assert fixed["quantity"] == 1 and "line_total" in note
    bad, why = repair_item({"id": "i", "product_id": "p", "quantity": -5, "unit_price": 19.99, "line_total": 25.0}, {"p"})
    assert bad is None and "not a whole number" in why
    missing, why = repair_item({"id": "i", "product_id": "nope", "quantity": 1, "unit_price": 1, "line_total": 1}, {"p"})
    assert missing is None and "catalog" in why


async def test_dirty_batch_is_repaired_reprocessed_and_verified(app_client):
    from engine import recovery, stream, medallion
    from lib.db import db

    gold_before = await db.gold_daily_metrics.find_one({"date": today_iso()}) or {}
    fault = (await app_client.post("/ops/faults", json={"kind": "dirty_batch", "params": {"rows": 80}})).json()
    prefix = f"FAULT-{fault['id'][:8]}-"
    while await stream.drain(5000):
        pass
    await medallion.run_pipeline(trigger="pytest")
    quarantined = await db.quarantine.count_documents({"$or": [{"entity_id": {"$regex": f"^{prefix}"}},
                                                               {"payload_snippet.order_id": {"$regex": f"^{prefix}"}}]})
    assert quarantined > 30  # the defects really were caught

    rep = (await app_client.post("/recovery/run")).json()
    assert rep["outcome"].get("recovered", 0) > 0
    assert rep["integrity_after"]["passed"], rep["integrity_after"]

    # negative-quantity orders: item restored, total = 19.99 (was 0 after the item was stripped)
    fixed_items = await db.silver_order_items.count_documents({"order_id": {"$regex": f"^{prefix}"}, "quantity": 1})
    assert fixed_items > 0
    repaired = await db.silver_orders.find({"id": {"$regex": f"^{prefix}"}, "quality_flags": "recovered_by_playbook"}).to_list(None)
    assert repaired and all(abs(o["total_amount"] - 19.99) < 0.01 for o in repaired)
    # null-customer orders that had a payment were repaired from the payment's customer id
    notes = [e["note"] for e in rep["examples"]] + [q.get("recovery_note", "") async for q in db.quarantine.find(
        {"entity_id": {"$regex": f"^{prefix}"}, "status": "recovered"})]
    assert any("payment record" in n for n in notes)
    # null-customer orders WITHOUT a payment cannot be repaired honestly → dead letter with reason
    assert await db.quarantine.count_documents({"entity_id": {"$regex": f"^{prefix}"}, "status": "dead_letter"}) > 0
    # their payments (if any) were reprocessed once the order existed
    assert await db.silver_payments.count_documents({"order_id": {"$regex": f"^{prefix}"}}) > 0

    gold_after = await db.gold_daily_metrics.find_one({"date": today_iso()})
    assert gold_after["revenue"] > (gold_before.get("revenue") or 0)   # Gold reflects the recovered orders

    # unknown products may still arrive → retried, then dead-lettered; the fault status is earned, not declared
    f = await db.quality_faults.find_one({"id": fault["id"]})
    assert f["status"] == "recovery_pending" and f["verification"]["integrity"]["passed"]
    for _ in range(recovery.MAX_ATTEMPTS):
        await recovery.run_playbook(trigger="pytest")
    f = await db.quality_faults.find_one({"id": fault["id"]})
    assert f["status"] == "resolved_with_dead_letters", f["verification"]
    assert "open" not in f["verification"]["quarantine_rows"] and "pending_retry" not in f["verification"]["quarantine_rows"]
    dl = (await app_client.get("/recovery/dead-letters")).json()
    assert dl and all(d.get("recovery_note") for d in dl)
