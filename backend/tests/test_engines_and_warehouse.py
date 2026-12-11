"""Medallion engines and the Postgres warehouse.

* pandas vs Spark parity on the same corrupted, incrementally-delivered data
* star-schema build (pure) and a full load + SQL reports against PostgreSQL
"""

import math
import os
from datetime import datetime, timezone

import pytest

from tests.conftest import reset_db
from lib.settings import reset_settings

NOW = datetime(2026, 11, 30, 12, tzinfo=timezone.utc)


async def _run_engine(engine: str, lake_dir: str, monkeypatch) -> dict:
    from engine import medallion, stream
    from engine.generator import EnterpriseGenerator, GenConfig
    from lib.db import db

    monkeypatch.setenv("DATAFORGE_PROCESSING_ENGINE", engine)
    monkeypatch.setenv("DATAFORGE_LAKE_URI", lake_dir)
    reset_settings()
    await reset_db()
    await stream.ensure_capped()
    await db.bronze_events.create_index("event_id", unique=True)
    events = EnterpriseGenerator(GenConfig(scenario="quality_degradation", seed="parity", num_customers=200,
                                           num_products=40, num_suppliers=8, num_orders=1500, window_days=60),
                                 now=NOW).generate()["events"]
    half = len(events) // 2
    runs = []
    for chunk in (events[:half], events[half:]):  # two incremental slices: exercises merge/upsert + late shipments
        await stream.publish_events(chunk)
        while await stream.drain(5000):
            pass
        runs.append(await medallion.run_pipeline(trigger="pytest"))
    gold = await db.gold_daily_metrics.find({}, {"_id": 0, "computed_at": 0}).to_list(None)
    reasons = await db.quarantine.aggregate([{"$group": {"_id": "$reason", "n": {"$sum": 1}}}]).to_list(None)
    counts = {c: await db[c].count_documents({}) for c in
              ("silver_customers", "silver_orders", "silver_order_items", "silver_shipments", "silver_payments",
               "gold_customer_360", "gold_supplier_scorecard")}
    return {"runs": runs, "gold": {g["date"]: g for g in gold}, "reasons": {r["_id"]: r["n"] for r in reasons},
            "counts": counts}


@pytest.mark.spark
async def test_pandas_and_spark_engines_produce_identical_silver_and_gold(monkeypatch, tmp_path):
    pdx = await _run_engine("pandas", str(tmp_path / "lake_pandas"), monkeypatch)
    spk = await _run_engine("spark", str(tmp_path / "lake_spark"), monkeypatch)
    reset_settings()
    assert [r["status"] for r in spk["runs"]] == ["completed", "completed"]
    assert all(r["engine"] == "spark" for r in spk["runs"])
    assert pdx["counts"] == spk["counts"]
    assert pdx["reasons"] == spk["reasons"] and sum(pdx["reasons"].values()) > 0
    assert [r["quality"]["overall_score"] for r in pdx["runs"]] == [r["quality"]["overall_score"] for r in spk["runs"]]
    assert pdx["gold"].keys() == spk["gold"].keys()
    fields = ("revenue", "orders_total", "orders_completed", "orders_cancelled", "units", "aov", "cancellation_rate",
              "active_customers", "new_customers", "shipments", "on_time_rate", "avg_transit_days",
              "region_metrics", "category_revenue")
    for day, a in pdx["gold"].items():
        b = spk["gold"][day]
        for f in fields:
            va, vb = a.get(f), b.get(f)
            if isinstance(va, (int, float)) and isinstance(vb, (int, float)):
                assert math.isclose(va, vb, rel_tol=1e-6, abs_tol=0.011), (day, f, va, vb)
            else:
                assert va == vb, (day, f, va, vb)


def test_star_schema_build_is_consistent():
    from engine import warehouse
    import pandas as pd

    silver = {
        "customers": pd.DataFrame([{"id": "c1", "name": "A", "segment": "SMB", "region": "EMEA",
                                    "signup_date": "2026-01-01T00:00:00+00:00"}]),
        "suppliers": pd.DataFrame([{"id": "s1", "name": "S", "region": "EMEA", "reliability_score": 0.9,
                                    "lead_time_days": 5}]),
        "products": pd.DataFrame([{"id": "p1", "name": "P", "category": "Tools", "unit_price": 10.0,
                                   "unit_cost": 6.0, "supplier_id": "s1", "stock_level": 3, "reorder_point": 5}]),
        "orders": pd.DataFrame([{"id": "o1", "customer_id": "c1", "order_date": "2026-02-03T10:00:00+00:00",
                                 "status": "delivered", "total_amount": 20.0, "units": 2, "item_count": 1},
                                {"id": "o2", "customer_id": "ghost", "order_date": "2026-02-04T10:00:00+00:00",
                                 "status": "placed", "total_amount": 5.0, "units": 1, "item_count": 1}]),
        "order_items": pd.DataFrame([{"id": "i1", "order_id": "o1", "product_id": "p1", "quantity": 2,
                                      "unit_price": 10.0, "line_total": 20.0}]),
        "shipments": pd.DataFrame([{"id": "sh1", "order_id": "o1", "ship_date": "2026-02-05T00:00:00+00:00",
                                    "transit_days": 3, "promised_days": 5, "on_time": True}]),
        "payments": pd.DataFrame([{"id": "pay1", "order_id": "o1", "amount": 20.0, "paid_at": "2026-02-03T11:00:00+00:00"}]),
    }
    star = warehouse.build_star(silver)
    assert list(star["dim_date"]["date_key"]) == [20260203, 20260204, 20260205]
    assert list(star["fact_orders"]["order_id"]) == ["o1"]  # orphan customer ref dropped
    assert star["fact_order_items"]["line_cost"].iloc[0] == 12.0
    assert star["fact_order_items"]["date_key"].iloc[0] == 20260203


def test_adhoc_sql_guard_rejects_writes():
    from engine import warehouse

    for bad in ("DELETE FROM dw.fact_orders", "select 1; drop table dw.dim_date", "update dw.dim_date set year=1",
                "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x"):
        with pytest.raises((ValueError, warehouse.WarehouseNotConfigured)):
            warehouse.run_sql_sync(bad)


@pytest.mark.warehouse
async def test_warehouse_load_and_reports(seeded_platform, monkeypatch):
    from engine import warehouse

    monkeypatch.setenv("DATAFORGE_WAREHOUSE_URL", os.environ["DATAFORGE_TEST_WAREHOUSE_URL"])
    reset_settings()
    try:
        res = await warehouse.load_from_lake()
        assert res["rows"]["fact_orders"] > 1000 and res["rows"]["dim_date"] > 100
        st = await warehouse.status()
        assert st["loaded"] and st["tables"]["fact_order_items"] == res["rows"]["fact_order_items"]
        for name in warehouse.REPORTS:
            rep = await warehouse.run_report(name)
            assert rep["row_count"] > 0, name
        margin = await warehouse.run_report("category_margin")
        assert all(0 < r["gross_margin_pct"] < 100 for r in margin["rows"])
        q = await warehouse.run_sql("SELECT count(*) AS n FROM dw.fact_orders")
        assert q["rows"][0]["n"] == res["rows"]["fact_orders"]
    finally:
        reset_settings()
