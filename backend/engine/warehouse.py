"""PostgreSQL dimensional warehouse (optional, enabled by DATAFORGE_WAREHOUSE_URL).

Why Postgres here and only here: the star schema answers relational, multi-join,
window-function reporting (cohorts, margin by category, supplier OTIF quartiles)
that is awkward in Mongo aggregation. MongoDB remains the operational store;
the warehouse is loaded *from the Parquet lake's Silver layer* — one direction,
full refresh in a single transaction, so it never diverges from the lake.

Schema `dw`:
    dim_date, dim_customer, dim_product, dim_supplier
    fact_orders, fact_order_items, fact_shipments, fact_payments
"""

from __future__ import annotations

import asyncio
import io
import logging
import re
import time
import uuid
from datetime import datetime, timezone

import pandas as pd

from lib.settings import get_settings

logger = logging.getLogger(__name__)

DDL = """
CREATE SCHEMA IF NOT EXISTS dw;
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key integer PRIMARY KEY, full_date date NOT NULL, year smallint, quarter smallint,
    month smallint, day smallint, iso_dow smallint, is_weekend boolean, month_start date);
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_id text PRIMARY KEY, name text, segment text, region text, country text,
    credit_limit numeric, status text, signup_date timestamptz);
CREATE TABLE IF NOT EXISTS dw.dim_supplier (
    supplier_id text PRIMARY KEY, name text, region text, category text,
    reliability_score double precision, lead_time_days integer);
CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_id text PRIMARY KEY, name text, sku text, category text, unit_price numeric(12,2),
    unit_cost numeric(12,2), supplier_id text REFERENCES dw.dim_supplier(supplier_id) DEFERRABLE INITIALLY DEFERRED,
    stock_level integer, reorder_point integer);
CREATE TABLE IF NOT EXISTS dw.fact_orders (
    order_id text PRIMARY KEY, customer_id text REFERENCES dw.dim_customer(customer_id) DEFERRABLE INITIALLY DEFERRED,
    date_key integer REFERENCES dw.dim_date(date_key) DEFERRABLE INITIALLY DEFERRED,
    order_ts timestamptz, status text, channel text, region text, item_count integer, units integer,
    total_amount numeric(14,2), discount_rate double precision);
CREATE TABLE IF NOT EXISTS dw.fact_order_items (
    item_id text PRIMARY KEY, order_id text, product_id text, date_key integer,
    quantity integer, unit_price numeric(12,2), line_total numeric(14,2), line_cost numeric(14,2));
CREATE TABLE IF NOT EXISTS dw.fact_shipments (
    shipment_id text PRIMARY KEY, order_id text, date_key integer, carrier text,
    promised_days integer, transit_days integer, on_time boolean, status text);
CREATE TABLE IF NOT EXISTS dw.fact_payments (
    payment_id text PRIMARY KEY, order_id text, customer_id text, date_key integer,
    amount numeric(14,2), method text, status text);
CREATE INDEX IF NOT EXISTS ix_fact_orders_date ON dw.fact_orders(date_key);
CREATE INDEX IF NOT EXISTS ix_fact_orders_customer ON dw.fact_orders(customer_id);
CREATE INDEX IF NOT EXISTS ix_fact_items_order ON dw.fact_order_items(order_id);
CREATE INDEX IF NOT EXISTS ix_fact_items_product ON dw.fact_order_items(product_id);
CREATE INDEX IF NOT EXISTS ix_fact_ship_order ON dw.fact_shipments(order_id);
"""

LOAD_ORDER = ["dim_date", "dim_customer", "dim_supplier", "dim_product",
              "fact_orders", "fact_order_items", "fact_shipments", "fact_payments"]

# Named, reviewed analytical SQL. Each is a read-only SELECT over the star schema.
REPORTS: dict[str, dict] = {
    "monthly_revenue_by_region": {
        "title": "Monthly revenue by region with month-over-month growth",
        "sql": """
WITH m AS (
  SELECT d.month_start, o.region, SUM(o.total_amount) AS revenue, COUNT(*) AS orders
  FROM dw.fact_orders o JOIN dw.dim_date d USING (date_key)
  WHERE o.status NOT IN ('cancelled','unknown')
  GROUP BY 1, 2)
SELECT month_start, region, ROUND(revenue, 2) AS revenue, orders,
       ROUND(revenue / NULLIF(orders, 0), 2) AS aov,
       ROUND(100.0 * (revenue - LAG(revenue) OVER w) / NULLIF(LAG(revenue) OVER w, 0), 2) AS mom_growth_pct
FROM m WINDOW w AS (PARTITION BY region ORDER BY month_start)
ORDER BY month_start DESC, revenue DESC
LIMIT 96""",
    },
    "category_margin": {
        "title": "Gross margin by product category",
        "sql": """
SELECT p.category, ROUND(SUM(i.line_total), 2) AS revenue, ROUND(SUM(i.line_cost), 2) AS cost,
       ROUND(100.0 * (SUM(i.line_total) - SUM(i.line_cost)) / NULLIF(SUM(i.line_total), 0), 2) AS gross_margin_pct,
       SUM(i.quantity) AS units,
       RANK() OVER (ORDER BY SUM(i.line_total) - SUM(i.line_cost) DESC) AS margin_rank
FROM dw.fact_order_items i
JOIN dw.fact_orders o ON o.order_id = i.order_id AND o.status NOT IN ('cancelled','unknown')
JOIN dw.dim_product p ON p.product_id = i.product_id
GROUP BY p.category ORDER BY margin_rank""",
    },
    "cohort_retention": {
        "title": "Monthly cohort retention (share of each signup cohort ordering N months later)",
        "sql": """
WITH firsts AS (
  SELECT customer_id, date_trunc('month', MIN(order_ts))::date AS cohort
  FROM dw.fact_orders WHERE status NOT IN ('cancelled','unknown') GROUP BY 1),
act AS (
  SELECT DISTINCT o.customer_id, f.cohort,
         (EXTRACT(year FROM age(date_trunc('month', o.order_ts), f.cohort)) * 12
          + EXTRACT(month FROM age(date_trunc('month', o.order_ts), f.cohort)))::int AS month_n
  FROM dw.fact_orders o JOIN firsts f USING (customer_id)
  WHERE o.status NOT IN ('cancelled','unknown')),
sizes AS (SELECT cohort, COUNT(*) AS cohort_size FROM firsts GROUP BY 1)
SELECT a.cohort, s.cohort_size, a.month_n, COUNT(*) AS active_customers,
       ROUND(100.0 * COUNT(*) / s.cohort_size, 2) AS retention_pct
FROM act a JOIN sizes s USING (cohort)
WHERE a.month_n BETWEEN 0 AND 6
GROUP BY a.cohort, s.cohort_size, a.month_n
ORDER BY a.cohort DESC, a.month_n
LIMIT 120""",
    },
    "supplier_otif": {
        "title": "Supplier on-time performance with quartiles",
        "sql": """
WITH order_supplier AS (
  SELECT DISTINCT ON (i.order_id) i.order_id, p.supplier_id
  FROM dw.fact_order_items i JOIN dw.dim_product p USING (product_id)
  ORDER BY i.order_id, i.line_total DESC)
SELECT s.supplier_id, s.name, s.region, COUNT(*) AS shipments,
       ROUND(AVG(CASE WHEN sh.on_time THEN 1 ELSE 0 END)::numeric, 4) AS on_time_rate,
       ROUND(AVG(sh.transit_days)::numeric, 2) AS avg_transit_days,
       NTILE(4) OVER (ORDER BY AVG(CASE WHEN sh.on_time THEN 1 ELSE 0 END)) AS otif_quartile
FROM dw.fact_shipments sh
JOIN order_supplier os USING (order_id)
JOIN dw.dim_supplier s ON s.supplier_id = os.supplier_id
GROUP BY s.supplier_id, s.name, s.region
ORDER BY on_time_rate ASC""",
    },
    "channel_segment_cancellation": {
        "title": "Cancellation rate by channel and customer segment",
        "sql": """
SELECT o.channel, c.segment, COUNT(*) AS orders,
       SUM(CASE WHEN o.status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled,
       ROUND(100.0 * AVG(CASE WHEN o.status = 'cancelled' THEN 1 ELSE 0 END), 2) AS cancellation_pct
FROM dw.fact_orders o JOIN dw.dim_customer c USING (customer_id)
GROUP BY o.channel, c.segment HAVING COUNT(*) >= 20
ORDER BY cancellation_pct DESC""",
    },
    "rfm_scores": {
        "title": "RFM quintile scoring of customers (top 100 by monetary value)",
        "sql": """
WITH base AS (
  SELECT customer_id, MAX(order_ts) AS last_ts, COUNT(*) AS frequency, SUM(total_amount) AS monetary
  FROM dw.fact_orders WHERE status NOT IN ('cancelled','unknown') GROUP BY 1),
scored AS (
  SELECT b.*, NTILE(5) OVER (ORDER BY last_ts) AS r, NTILE(5) OVER (ORDER BY frequency) AS f,
         NTILE(5) OVER (ORDER BY monetary) AS m FROM base b)
SELECT s.customer_id, c.name, c.segment, s.frequency, ROUND(s.monetary, 2) AS monetary,
       s.last_ts::date AS last_order, s.r, s.f, s.m, (s.r::text || s.f::text || s.m::text) AS rfm_code
FROM scored s JOIN dw.dim_customer c USING (customer_id)
ORDER BY s.monetary DESC LIMIT 100""",
    },
    "weekday_profile": {
        "title": "Demand profile by ISO weekday",
        "sql": """
SELECT d.iso_dow, d.is_weekend, COUNT(*) AS orders, ROUND(SUM(o.total_amount), 2) AS revenue,
       ROUND(AVG(o.total_amount), 2) AS avg_order_value
FROM dw.fact_orders o JOIN dw.dim_date d USING (date_key)
WHERE o.status NOT IN ('cancelled','unknown')
GROUP BY d.iso_dow, d.is_weekend ORDER BY d.iso_dow""",
    },
}

_SELECT_ONLY = re.compile(r"^\s*(with|select)\b", re.IGNORECASE)
_FORBIDDEN = re.compile(r"\b(insert|update|delete|drop|alter|create|grant|revoke|truncate|copy|call|do|vacuum|set|reset|lock)\b",
                        re.IGNORECASE)


class WarehouseNotConfigured(RuntimeError):
    pass


def enabled() -> bool:
    return bool(get_settings().warehouse_url)


def _conninfo() -> str:
    url = get_settings().warehouse_url
    if not url:
        raise WarehouseNotConfigured("DATAFORGE_WAREHOUSE_URL is not set")
    return re.sub(r"^postgresql\+psycopg://", "postgresql://", url)


def _connect():
    import psycopg

    return psycopg.connect(_conninfo(), connect_timeout=5)


# ------------------------------------------------------------------ transforms (lake → star)
def _date_key(ts: pd.Series) -> pd.Series:
    t = pd.to_datetime(ts, utc=True, errors="coerce")
    return (t.dt.year * 10000 + t.dt.month * 100 + t.dt.day).astype("Int64")


def build_star(silver: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Pure function: Silver tables → star-schema frames (unit-tested without a database)."""
    orders = silver["orders"].copy()
    items = silver["order_items"].copy()
    products = silver["products"].copy()
    ships = silver["shipments"].copy()
    pays = silver["payments"].copy()
    custs = silver["customers"].copy()
    sups = silver["suppliers"].copy()

    stamps = [pd.to_datetime(orders.get("order_date"), utc=True, errors="coerce"),
              pd.to_datetime(ships.get("ship_date"), utc=True, errors="coerce"),
              pd.to_datetime(pays.get("paid_at"), utc=True, errors="coerce")]
    all_days = pd.concat([s for s in stamps if s is not None]).dropna().dt.normalize()
    if all_days.empty:
        dates = pd.DatetimeIndex([], tz="UTC")
    else:
        dates = pd.date_range(all_days.min(), all_days.max(), freq="D", tz="UTC")
    dim_date = pd.DataFrame({"full_date": dates.date})
    dim_date["date_key"] = dates.year * 10000 + dates.month * 100 + dates.day
    dim_date["year"] = dates.year
    dim_date["quarter"] = dates.quarter
    dim_date["month"] = dates.month
    dim_date["day"] = dates.day
    dim_date["iso_dow"] = dates.day_of_week + 1
    dim_date["is_weekend"] = dates.day_of_week >= 5
    dim_date["month_start"] = dates.tz_localize(None).to_period("M").to_timestamp().date if len(dates) else []

    dim_customer = pd.DataFrame({
        "customer_id": custs["id"], "name": custs.get("name"), "segment": custs.get("segment"),
        "region": custs.get("region"), "country": custs.get("country"),
        "credit_limit": pd.to_numeric(custs.get("credit_limit"), errors="coerce"),
        "status": custs.get("status"), "signup_date": pd.to_datetime(custs.get("signup_date"), utc=True, errors="coerce"),
    }).drop_duplicates("customer_id")
    dim_supplier = pd.DataFrame({
        "supplier_id": sups["id"], "name": sups.get("name"), "region": sups.get("region"),
        "category": sups.get("category"),
        "reliability_score": pd.to_numeric(sups.get("reliability_score"), errors="coerce"),
        "lead_time_days": pd.to_numeric(sups.get("lead_time_days"), errors="coerce").round().astype("Int64"),
    }).drop_duplicates("supplier_id")
    dim_product = pd.DataFrame({
        "product_id": products["id"], "name": products.get("name"), "sku": products.get("sku"),
        "category": products.get("category"),
        "unit_price": pd.to_numeric(products.get("unit_price"), errors="coerce"),
        "unit_cost": pd.to_numeric(products.get("unit_cost"), errors="coerce"),
        "supplier_id": products.get("supplier_id"),
        "stock_level": pd.to_numeric(products.get("stock_level"), errors="coerce").round().astype("Int64"),
        "reorder_point": pd.to_numeric(products.get("reorder_point"), errors="coerce").round().astype("Int64"),
    }).drop_duplicates("product_id")

    fact_orders = pd.DataFrame({
        "order_id": orders["id"], "customer_id": orders["customer_id"],
        "date_key": _date_key(orders["order_date"]),
        "order_ts": pd.to_datetime(orders["order_date"], utc=True, errors="coerce"),
        "status": orders.get("status"), "channel": orders.get("channel"), "region": orders.get("region"),
        "item_count": pd.to_numeric(orders.get("item_count"), errors="coerce").astype("Int64"),
        "units": pd.to_numeric(orders.get("units"), errors="coerce").astype("Int64"),
        "total_amount": pd.to_numeric(orders.get("total_amount"), errors="coerce"),
        "discount_rate": pd.to_numeric(orders.get("discount_rate"), errors="coerce"),
    }).drop_duplicates("order_id")
    # orphan rows can't violate FKs: silver already enforced them, this is a safety net
    fact_orders = fact_orders[fact_orders["customer_id"].isin(dim_customer["customer_id"])]

    cost = dim_product.set_index("product_id")["unit_cost"]
    odate = fact_orders.set_index("order_id")["date_key"]
    fact_items = pd.DataFrame({
        "item_id": items["id"], "order_id": items["order_id"], "product_id": items["product_id"],
        "date_key": items["order_id"].map(odate).astype("Int64"),
        "quantity": pd.to_numeric(items["quantity"], errors="coerce").astype("Int64"),
        "unit_price": pd.to_numeric(items["unit_price"], errors="coerce"),
        "line_total": pd.to_numeric(items["line_total"], errors="coerce"),
    }).drop_duplicates("item_id")
    fact_items["line_cost"] = (fact_items["product_id"].map(cost).astype(float) * fact_items["quantity"].astype(float)).round(2)

    fact_ship = pd.DataFrame({
        "shipment_id": ships["id"], "order_id": ships["order_id"], "date_key": _date_key(ships["ship_date"]),
        "carrier": ships.get("carrier"),
        "promised_days": pd.to_numeric(ships.get("promised_days"), errors="coerce").astype("Int64"),
        "transit_days": pd.to_numeric(ships.get("transit_days"), errors="coerce").astype("Int64"),
        "on_time": ships.get("on_time").astype("boolean") if "on_time" in ships else None,
        "status": ships.get("status"),
    }).drop_duplicates("shipment_id")
    fact_pay = pd.DataFrame({
        "payment_id": pays["id"], "order_id": pays["order_id"], "customer_id": pays.get("customer_id"),
        "date_key": _date_key(pays["paid_at"]),
        "amount": pd.to_numeric(pays.get("amount"), errors="coerce"),
        "method": pays.get("method"), "status": pays.get("status"),
    }).drop_duplicates("payment_id")

    return {"dim_date": dim_date, "dim_customer": dim_customer, "dim_supplier": dim_supplier,
            "dim_product": dim_product, "fact_orders": fact_orders, "fact_order_items": fact_items,
            "fact_shipments": fact_ship, "fact_payments": fact_pay}


COLUMNS = {
    "dim_date": ["date_key", "full_date", "year", "quarter", "month", "day", "iso_dow", "is_weekend", "month_start"],
    "dim_customer": ["customer_id", "name", "segment", "region", "country", "credit_limit", "status", "signup_date"],
    "dim_supplier": ["supplier_id", "name", "region", "category", "reliability_score", "lead_time_days"],
    "dim_product": ["product_id", "name", "sku", "category", "unit_price", "unit_cost", "supplier_id", "stock_level", "reorder_point"],
    "fact_orders": ["order_id", "customer_id", "date_key", "order_ts", "status", "channel", "region", "item_count",
                    "units", "total_amount", "discount_rate"],
    "fact_order_items": ["item_id", "order_id", "product_id", "date_key", "quantity", "unit_price", "line_total", "line_cost"],
    "fact_shipments": ["shipment_id", "order_id", "date_key", "carrier", "promised_days", "transit_days", "on_time", "status"],
    "fact_payments": ["payment_id", "order_id", "customer_id", "date_key", "amount", "method", "status"],
}


def _copy(cur, table: str, df: pd.DataFrame) -> int:
    cols = COLUMNS[table]
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=False, na_rep="\\N", date_format="%Y-%m-%dT%H:%M:%S%z")
    buf.seek(0)
    with cur.copy(f"COPY dw.{table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')") as cp:
        while chunk := buf.read(1 << 20):
            cp.write(chunk)
    return len(df)


def load_from_lake_sync() -> dict:
    """Full refresh of the star schema from lake Silver, in ONE transaction:
    readers keep seeing the previous load until COMMIT."""
    from engine import lake

    started = time.perf_counter()
    silver = {t: lake.read_table("silver", t) for t in
              ("orders", "order_items", "products", "shipments", "payments", "customers", "suppliers")}
    if silver["orders"].empty:
        raise ValueError("lake silver/orders is empty — run a pipeline first")
    star = build_star(silver)
    counts: dict[str, int] = {}
    with _connect() as conn:
        with conn.cursor() as cur:
            cur.execute(DDL)
            cur.execute("TRUNCATE " + ", ".join(f"dw.{t}" for t in reversed(LOAD_ORDER)))
            for t in LOAD_ORDER:
                counts[t] = _copy(cur, t, star[t])
        conn.commit()
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("ANALYZE dw.fact_orders; ANALYZE dw.fact_order_items;")
    return {"rows": counts, "duration_ms": int((time.perf_counter() - started) * 1000)}


def run_report_sync(name: str) -> dict:
    if name not in REPORTS:
        raise KeyError(name)
    return _query(REPORTS[name]["sql"], limit=500) | {"name": name, "title": REPORTS[name]["title"]}


def run_sql_sync(sql: str, limit: int = 500) -> dict:
    """Operator ad-hoc SQL: single read-only SELECT/WITH, read-only transaction, 5s timeout."""
    stmt = sql.strip().rstrip(";")
    if ";" in stmt:
        raise ValueError("only a single statement is allowed")
    if not _SELECT_ONLY.match(stmt) or _FORBIDDEN.search(stmt):
        raise ValueError("only read-only SELECT / WITH queries are allowed")
    return _query(stmt, limit=limit)


def _query(sql: str, limit: int) -> dict:
    started = time.perf_counter()
    with _connect() as conn:
        conn.read_only = True
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '5s'")
            cur.execute(sql)
            cols = [d.name for d in cur.description or []]
            rows = cur.fetchmany(limit)
    out_rows = [{c: _json(v) for c, v in zip(cols, r)} for r in rows]
    return {"columns": cols, "rows": out_rows, "row_count": len(out_rows), "truncated": len(out_rows) >= limit,
            "duration_ms": int((time.perf_counter() - started) * 1000)}


def _json(v):
    from decimal import Decimal

    if isinstance(v, Decimal):
        return float(v)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v


def status_sync() -> dict:
    if not enabled():
        return {"enabled": False, "reason": "DATAFORGE_WAREHOUSE_URL not set"}
    try:
        with _connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT to_regclass('dw.fact_orders') IS NOT NULL")
            ready = cur.fetchone()[0]
            tables = {}
            if ready:
                for t in LOAD_ORDER:
                    cur.execute(f"SELECT count(*) FROM dw.{t}")
                    tables[t] = cur.fetchone()[0]
            cur.execute("SHOW server_version")
            version = cur.fetchone()[0]
        return {"enabled": True, "reachable": True, "loaded": bool(ready and tables.get("fact_orders")),
                "tables": tables, "server_version": version}
    except Exception as exc:
        return {"enabled": True, "reachable": False, "error": str(exc)[:300]}


# ------------------------------------------------------------------ async wrappers (FastAPI)
async def load_from_lake(db=None, trigger: str = "manual") -> dict:
    res = await asyncio.to_thread(load_from_lake_sync)
    if db is not None:
        await db.warehouse_loads.insert_one({"id": str(uuid.uuid4()), "at": datetime.now(timezone.utc),
                                             "trigger": trigger, **res})
    return res


async def run_report(name: str) -> dict:
    return await asyncio.to_thread(run_report_sync, name)


async def run_sql(sql: str, limit: int = 500) -> dict:
    return await asyncio.to_thread(run_sql_sync, sql, limit)


async def status() -> dict:
    return await asyncio.to_thread(status_sync)
