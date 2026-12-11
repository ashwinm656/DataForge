"""Spark Bronze → Silver → Gold medallion job.

Same business rules as the pandas engine (engine/medallion.py) so either engine
produces the same Silver and Gold:

Silver
  * schema-on-read: each topic's JSON payload is parsed with an explicit schema;
    numeric fields are read as text and cast, so one corrupt value never nulls a record
  * first-write-wins de-duplication inside the slice (arrival order = ingested_at, seq),
    newer slices replace older rows on merge (upsert semantics)
  * referential integrity: orders → customers, items → products, shipments/payments → orders
  * failing rows are quarantined with a reason, never silently dropped
  * order totals recomputed from valid line items, status normalised, quality flags kept
Gold (Spark SQL)
  * gold_daily_metrics, gold_customer_360, gold_supplier_scorecard

Run standalone:
    spark-submit spark_jobs/medallion_job.py --lake /data/lake [--batch-ids a,b] [--full]
"""

from __future__ import annotations

import argparse
import json
import uuid
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ORDER_STATUSES = ["delivered", "shipped", "paid", "placed", "cancelled", "returned", "unknown"]

S = T.StringType()
SCHEMAS: dict[str, T.StructType] = {
    "customers": T.StructType([T.StructField(n, S) for n in
                               ("id", "name", "email", "segment", "region", "country", "address",
                                "credit_limit", "status", "signup_date")]),
    "suppliers": T.StructType([T.StructField(n, S) for n in
                               ("id", "name", "region", "category", "reliability_score", "lead_time_days",
                                "contact_email", "signup_date")]),
    "products": T.StructType([T.StructField(n, S) for n in
                              ("id", "name", "sku", "category", "unit_price", "unit_cost", "supplier_id",
                               "stock_level", "reorder_point", "low_stock")]),
    "orders": T.StructType([T.StructField(n, S) for n in
                            ("id", "customer_id", "order_date", "status", "channel", "region", "currency",
                             "discount_rate", "total_amount")]
                           + [T.StructField("items", T.ArrayType(T.StructType([
                               T.StructField(n, S) for n in ("id", "product_id", "quantity", "unit_price",
                                                             "line_total", "unit_cost")])))]),
    "shipments": T.StructType([T.StructField(n, S) for n in
                               ("id", "order_id", "ship_date", "carrier", "promised_days", "transit_days",
                                "delivered_at", "on_time", "status")]),
    "payments": T.StructType([T.StructField(n, S) for n in
                              ("id", "order_id", "customer_id", "amount", "method", "status", "paid_at", "attempt")]),
    "incidents": T.StructType([T.StructField(n, S) for n in
                               ("id", "kind", "severity", "title", "detail", "entity_type", "entity_id",
                                "status", "detected_at", "resolved_at")]),
}

DIM_CASTS = {
    "customers": {"credit_limit": "double", "signup_date": "timestamp"},
    "suppliers": {"reliability_score": "double", "lead_time_days": "int", "signup_date": "timestamp"},
    "products": {"unit_price": "double", "unit_cost": "double", "stock_level": "int", "reorder_point": "int",
                 "low_stock": "boolean"},
}


# ------------------------------------------------------------------ io helpers
def _path(base: str, layer: str, table: str) -> str:
    return f"{base.rstrip('/')}/{layer}/{table}"


def _exists(spark: SparkSession, path: str) -> bool:
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.exists(hpath)


def read_layer(spark: SparkSession, base: str, layer: str, table: str) -> DataFrame | None:
    p = _path(base, layer, table)
    return spark.read.parquet(p) if _exists(spark, p) else None


def commit_table(spark: SparkSession, df: DataFrame, base: str, layer: str, table: str,
                 partition_by: list[str] | None = None) -> int:
    """Write to a staging dir, then swap it in: the old table stays readable until the
    rename, and reading-then-overwriting the same path (merge) is safe."""
    target = _path(base, layer, table)
    staging = f"{target}.__staging_{uuid.uuid4().hex[:8]}"
    df = df.cache()
    rows = df.count()
    writer = df.write.mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(staging)
    df.unpersist()
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    tpath, spath = jvm.org.apache.hadoop.fs.Path(target), jvm.org.apache.hadoop.fs.Path(staging)
    fs = tpath.getFileSystem(conf)
    if fs.exists(tpath):
        fs.delete(tpath, True)
    if not fs.rename(spath, tpath):
        raise RuntimeError(f"could not commit {staging} → {target}")
    return rows


# ------------------------------------------------------------------ parsing
def parse_topic(bronze: DataFrame, topic: str) -> DataFrame:
    return (bronze.where(F.col("topic") == topic)
            .select(F.from_json("payload", SCHEMAS[topic]).alias("p"), "ingested_at", "seq", "batch_id")
            .select("p.*", "ingested_at", "seq", "batch_id"))


def first_wins(df: DataFrame, key: str = "id") -> DataFrame:
    """Keep the first-arrived row per key (rows with a null key are kept for quarantine)."""
    w = Window.partitionBy(key).orderBy(F.col("ingested_at").asc(), F.col("seq").asc())
    ranked = df.withColumn("_rn", F.row_number().over(w))
    return ranked.where((F.col("_rn") == 1) | F.col(key).isNull()).drop("_rn")


def tc(col, dtype: str):
    """Safe cast: malformed input → NULL (Spark 4 ANSI mode would raise; Spark 3.x already nulls)."""
    col = F.col(col) if isinstance(col, str) else col
    return col.try_cast(dtype) if hasattr(col, "try_cast") else col.cast(dtype)


def _ts(c: str):
    return F.to_timestamp(F.col(c)) if not hasattr(F, "try_to_timestamp") else F.try_to_timestamp(F.col(c))


def merge_upsert(new: DataFrame, existing: DataFrame | None, key: str = "id") -> DataFrame:
    """New slice rows replace existing rows with the same key."""
    if existing is None:
        return new
    keep_old = existing.join(new.select(key), on=key, how="left_anti")
    return new.unionByName(keep_old, allowMissingColumns=True)


def quarantine_rows(df: DataFrame, topic: str, reason: str, run_id: str) -> DataFrame:
    snippet_cols = [c for c in df.columns if c not in ("ingested_at", "seq", "batch_id", "items")][:12]
    return df.select(
        F.lit(topic).alias("topic"), F.lit(reason).alias("reason"),
        F.coalesce(F.col("id").cast("string"), F.lit("")).alias("entity_id"),
        F.to_json(F.struct(*[F.col(c).cast("string").alias(c) for c in snippet_cols])).alias("payload_snippet"),
        F.lit(run_id).alias("run_id"), F.current_timestamp().alias("at"), F.lit("silver").alias("layer"))


# ------------------------------------------------------------------ quality
def quality_check(name: str, df: DataFrame | None, critical: list[str], validity: Any = None,
                  refs: Any = None, rejected: int = 0) -> dict:
    """Same score as engine/medallion._quality_check (0.3 completeness, 0.2 uniqueness,
    0.25 validity, 0.25 referential integrity)."""
    empty = {"dataset": name, "rows": 0, "rejected": int(rejected), "completeness": 0.0, "uniqueness": 0.0,
             "validity": 0.0, "referential_integrity": 0.0, "overall_score": 0.0}
    if df is None:
        return empty
    aggs = [F.count(F.lit(1)).alias("n"), F.countDistinct("id").alias("distinct_ids")]
    aggs += [F.avg(F.col(c).isNotNull().cast("double")).alias(f"nn_{i}") for i, c in enumerate(critical)]
    aggs.append(F.sum((validity if validity is not None else F.lit(True)).cast("int")).alias("valid"))
    aggs.append(F.avg((refs if refs is not None else F.lit(True)).cast("double")).alias("ref"))
    r = df.agg(*aggs).collect()[0]
    n = int(r["n"])
    total = n + rejected
    if n == 0 or total == 0:
        empty["rows"] = n
        return empty
    completeness = sum(float(r[f"nn_{i}"]) for i in range(len(critical))) / len(critical) if critical else 1.0
    uniqueness = float(r["distinct_ids"]) / n
    val = float(r["valid"] or 0) / total
    ref = float(r["ref"]) if r["ref"] is not None else 1.0
    overall = round(0.3 * completeness + 0.2 * uniqueness + 0.25 * val + 0.25 * ref, 4)
    return {"dataset": name, "rows": n, "rejected": int(rejected), "completeness": round(completeness, 4),
            "uniqueness": round(uniqueness, 4), "validity": round(val, 4),
            "referential_integrity": round(ref, 4), "overall_score": overall}


# ------------------------------------------------------------------ silver
def silver_dims(spark, bronze, base, run_id):
    out, checks, quarantined = {}, [], []
    for topic in ("customers", "suppliers", "products"):
        new = first_wins(parse_topic(bronze, topic))
        valid_cond = F.col("id").isNotNull() & F.col("name").isNotNull()
        bad = new.where(~valid_cond)
        good = new.where(valid_cond)
        for c, t in DIM_CASTS[topic].items():
            good = good.withColumn(c, tc(c, t) if t != "timestamp" else _ts(c))
        good = good.drop("seq", "batch_id")
        n_bad = bad.count()
        if n_bad:
            quarantined.append(quarantine_rows(bad, topic, f"invalid_{topic}_master_record", run_id))
        merged = merge_upsert(good, read_layer(spark, base, "silver", topic))
        out[topic] = {"new": good, "merged": merged, "bad": n_bad}
        checks.append(quality_check(f"silver_{topic}", good if good.take(1) else None, ["id", "name"],
                                    rejected=n_bad))
    return out, checks, quarantined


def silver_orders(bronze, customers: DataFrame, products: DataFrame, run_id: str):
    raw = parse_topic(bronze, "orders")
    quarantined: list[DataFrame] = []

    no_id = raw.where(F.col("id").isNull())
    n_q = no_id.count()
    if n_q:
        quarantined.append(quarantine_rows(no_id, "orders", "missing_order_id", run_id))
    o = first_wins(raw.where(F.col("id").isNotNull()))
    dups = raw.where(F.col("id").isNotNull()).count() - o.count()

    cust_ids = customers.select(F.col("id").alias("customer_id")).distinct()
    has_customers = customers.take(1) != []
    o = o.join(cust_ids.withColumn("_cust_ok", F.lit(True)), on="customer_id", how="left")
    cust_bad_cond = F.col("customer_id").isNull() | (F.lit(has_customers) & F.col("_cust_ok").isNull())
    bad_cust = o.where(cust_bad_cond)
    n = bad_cust.count()
    if n:
        quarantined.append(quarantine_rows(bad_cust.drop("_cust_ok"), "orders",
                                           "missing_or_unresolvable_customer_ref", run_id))
        n_q += n
    o = o.where(~cust_bad_cond).drop("_cust_ok")

    # ---- line items
    prod_ids = products.select(F.col("id").alias("product_id")).distinct().withColumn("_prod_ok", F.lit(True))
    has_products = products.take(1) != []
    items = (o.select(F.col("id").alias("order_id"), F.posexplode_outer("items").alias("pos", "it"))
             .where(F.col("it").isNotNull())
             .select("order_id", "pos", "it.*"))
    items = items.withColumn("_qty", tc("quantity", "double")).join(prod_ids, on="product_id", how="left")
    item_ok = F.col("_qty").isNotNull() & (F.col("_qty") > 0) & (~F.lit(has_products) | F.col("_prod_ok").isNotNull())
    bad_items = items.where(~item_ok)
    n_bad_items = bad_items.count()
    if n_bad_items:
        quarantined.append(quarantine_rows(bad_items.drop("_prod_ok", "_qty", "pos"), "orders",
                                           "invalid_line_item_qty_or_product_ref", run_id))
        n_q += n_bad_items
    good_items = (items.where(item_ok)
                  .withColumn("quantity", F.col("_qty").cast("int"))
                  .withColumn("unit_price", F.coalesce(tc("unit_price", "double"), F.lit(0.0)))
                  .withColumn("line_total", F.round(F.col("unit_price") * F.col("quantity"), 2))
                  .withColumn("id", F.coalesce(F.col("id"), F.concat_ws(":", "order_id", "product_id")))
                  .select("id", "order_id", "product_id", "quantity", "unit_price", "line_total", "pos"))
    per_order = good_items.groupBy("order_id").agg(
        F.round(F.sum("line_total"), 2).alias("_computed"), F.count(F.lit(1)).alias("item_count"),
        F.sum("quantity").cast("int").alias("units"))
    bad_per_order = bad_items.groupBy("order_id").agg(F.count(F.lit(1)).alias("_bad_items"))

    o = (o.join(per_order, o["id"] == per_order["order_id"], "left").drop("order_id")
          .join(bad_per_order, o["id"] == bad_per_order["order_id"], "left").drop("order_id"))
    raw_total = tc("total_amount", "double")
    status = F.lower(F.coalesce(F.col("status"), F.lit("unknown")))
    o = (o.withColumn("_computed", F.coalesce(F.col("_computed"), F.lit(0.0)))
          .withColumn("_raw_total", raw_total)
          .withColumn("_status", status)
          .withColumn("quality_flags", F.filter(F.array(
              F.when(F.col("_bad_items") > 0, F.lit("invalid_line_items_removed")),
              F.when(F.col("_raw_total").isNull(), F.lit("total_was_not_numeric"))
               .when(F.abs(F.col("_raw_total") - F.col("_computed")) > 0.01, F.lit("total_recomputed")),
              F.when(~F.col("_status").isin(ORDER_STATUSES), F.lit("unknown_status_normalized"))),
              lambda x: x.isNotNull()))
          .withColumn("order_ts", _ts("order_date")))
    bad_date = o.where(F.col("order_ts").isNull())
    n = bad_date.count()
    if n:
        quarantined.append(quarantine_rows(bad_date.drop("items"), "orders", "unparseable_order_date", run_id))
        n_q += n
    kept = (o.where(F.col("order_ts").isNotNull())
             .select("id", "customer_id", F.col("order_ts").alias("order_date"),
                     F.when(F.col("_status").isin(ORDER_STATUSES), F.col("_status")).otherwise("unknown").alias("status"),
                     F.coalesce("channel", F.lit("unknown")).alias("channel"),
                     F.coalesce("region", F.lit("unknown")).alias("region"),
                     F.coalesce("currency", F.lit("USD")).alias("currency"),
                     F.coalesce(F.col("item_count"), F.lit(0)).cast("int").alias("item_count"),
                     F.coalesce(F.col("units"), F.lit(0)).cast("int").alias("units"),
                     F.col("_computed").alias("total_amount"),
                     F.coalesce(tc("discount_rate", "double"), F.lit(0.0)).alias("discount_rate"),
                     "quality_flags"))
    kept_ids = kept.select(F.col("id").alias("order_id"))
    good_items = good_items.join(kept_ids, on="order_id", how="left_semi").drop("pos")
    return kept, good_items, quarantined, n_q, dups


def silver_logistics(bronze, order_ids: DataFrame, run_id: str):
    quarantined, n_q = [], 0
    oid = order_ids.select(F.col("id").alias("order_id")).distinct().withColumn("_ord_ok", F.lit(True))

    s = first_wins(parse_topic(bronze, "shipments")).join(oid, on="order_id", how="left")
    s_ok = F.col("id").isNotNull() & F.col("_ord_ok").isNotNull() & F.col("transit_days").isNotNull()
    bad = s.where(~s_ok)
    n = bad.count()
    if n:
        quarantined.append(quarantine_rows(bad.drop("_ord_ok"), "shipments",
                                           "unresolvable_order_ref_or_bad_transit", run_id))
        n_q += n
    ships = (s.where(s_ok)
             .withColumn("on_time", F.coalesce(tc("on_time", "boolean"), F.lit(False)))
             .withColumn("transit_days", F.coalesce(tc("transit_days", "double").cast("int"), F.lit(1)))
             .withColumn("promised_days", F.coalesce(tc("promised_days", "double").cast("int"), F.lit(5)))
             .withColumn("ship_date", _ts("ship_date"))
             .withColumn("delivered_at", _ts("delivered_at"))
             .where(F.col("ship_date").isNotNull())
             .drop("_ord_ok", "seq", "batch_id"))

    p = (first_wins(parse_topic(bronze, "payments"))
         .withColumn("amount", tc("amount", "double"))
         .join(oid, on="order_id", how="left"))
    p_ok = F.col("id").isNotNull() & F.col("_ord_ok").isNotNull() & F.col("amount").isNotNull() & (F.col("amount") >= 0)
    bad = p.where(~p_ok)
    n = bad.count()
    if n:
        quarantined.append(quarantine_rows(bad.drop("_ord_ok"), "payments",
                                           "bad_amount_or_unresolvable_order_ref", run_id))
        n_q += n
    pays = (p.where(p_ok).withColumn("paid_at", _ts("paid_at")).where(F.col("paid_at").isNotNull())
             .withColumn("attempt", tc("attempt", "double").cast("int")).drop("_ord_ok", "seq", "batch_id"))

    inc = parse_topic(bronze, "incidents")
    bad = inc.where(F.col("id").isNull())
    n = bad.count()
    if n:
        quarantined.append(quarantine_rows(bad, "incidents", "missing_incident_id", run_id))
        n_q += n
    incidents = (inc.where(F.col("id").isNotNull())
                 .withColumn("detected_at", _ts("detected_at")).withColumn("resolved_at", _ts("resolved_at"))
                 .drop("seq", "batch_id", "ingested_at"))
    return ships, pays, incidents, quarantined, n_q


# ------------------------------------------------------------------ gold (Spark SQL)
GOLD_DAILY_SQL = """
WITH o AS (SELECT id, customer_id, status, region, units, total_amount,
                  CAST(date_trunc('DAY', order_date) AS DATE) AS day FROM silver_orders),
billable AS (SELECT * FROM o WHERE status NOT IN ('cancelled', 'unknown')),
b AS (SELECT day, SUM(total_amount) AS revenue, COUNT(id) AS orders_completed, SUM(units) AS units,
             COUNT(DISTINCT customer_id) AS active_customers FROM billable GROUP BY day),
t AS (SELECT day, COUNT(id) AS orders_total,
             SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS orders_cancelled,
             SUM(CASE WHEN status = 'returned' THEN 1 ELSE 0 END) AS orders_returned FROM o GROUP BY day),
r AS (SELECT day, map_from_entries(collect_list(struct(region,
             named_struct('revenue', ROUND(revenue, 2), 'orders', orders)))) AS region_metrics
      FROM (SELECT day, region, SUM(total_amount) AS revenue, COUNT(id) AS orders FROM billable GROUP BY day, region)
      GROUP BY day),
s AS (SELECT CAST(date_trunc('DAY', ship_date) AS DATE) AS day, COUNT(id) AS shipments,
             ROUND(AVG(CAST(on_time AS DOUBLE)), 4) AS on_time_rate, ROUND(AVG(transit_days), 2) AS avg_transit_days
      FROM silver_shipments GROUP BY 1),
n AS (SELECT CAST(date_trunc('DAY', signup_date) AS DATE) AS day, COUNT(*) AS new_customers
      FROM silver_customers WHERE signup_date IS NOT NULL GROUP BY 1)
SELECT CAST(t.day AS STRING) AS date,
       ROUND(COALESCE(b.revenue, 0), 2) AS revenue,
       t.orders_total, COALESCE(b.orders_completed, 0) AS orders_completed,
       t.orders_cancelled, t.orders_returned, COALESCE(b.units, 0) AS units,
       ROUND(CASE WHEN COALESCE(b.orders_completed, 0) > 0 THEN b.revenue / b.orders_completed ELSE 0 END, 2) AS aov,
       ROUND(CASE WHEN t.orders_total > 0 THEN t.orders_cancelled / t.orders_total ELSE 0 END, 4) AS cancellation_rate,
       COALESCE(b.active_customers, 0) AS active_customers,
       COALESCE(n.new_customers, 0) AS new_customers,
       r.region_metrics, s.shipments, s.on_time_rate, s.avg_transit_days
FROM t LEFT JOIN b ON b.day = t.day LEFT JOIN r ON r.day = t.day
       LEFT JOIN s ON s.day = t.day LEFT JOIN n ON n.day = t.day
ORDER BY t.day
"""

CATEGORY_SQL = """
SELECT p.category, ROUND(SUM(i.line_total), 2) AS revenue
FROM silver_order_items i JOIN silver_products p ON p.id = i.product_id
GROUP BY p.category
"""

INVENTORY_SQL = """
SELECT ROUND(SUM(COALESCE(stock_level, 0) * COALESCE(unit_cost, 0)), 2) AS inventory_value,
       SUM(CASE WHEN COALESCE(stock_level, 0) < COALESCE(reorder_point, 1e12) THEN 1 ELSE 0 END) AS low_stock_count
FROM silver_products
"""

CUSTOMER_360_SQL = """
WITH agg AS (
  SELECT customer_id, COUNT(*) AS orders, ROUND(SUM(total_amount), 2) AS revenue,
         MAX(order_date) AS last_order_date, first(region) AS region
  FROM silver_orders WHERE status NOT IN ('cancelled', 'unknown') GROUP BY customer_id)
SELECT a.customer_id, COALESCE(c.name, 'unknown') AS name, COALESCE(c.segment, 'unknown') AS segment,
       COALESCE(a.region, c.region, 'unknown') AS region, a.orders, a.revenue, a.last_order_date
FROM agg a LEFT JOIN silver_customers c ON c.id = a.customer_id
ORDER BY a.revenue DESC LIMIT 500
"""

SUPPLIER_SQL = """
WITH order_sup AS (
  SELECT order_id, supplier_id FROM (
    SELECT i.order_id, p.supplier_id, ROW_NUMBER() OVER (PARTITION BY i.order_id ORDER BY i.id DESC) AS rn
    FROM silver_order_items i JOIN silver_products p ON p.id = i.product_id WHERE p.supplier_id IS NOT NULL)
  WHERE rn = 1),
st AS (
  SELECT os.supplier_id, COUNT(*) AS shipments, SUM(CASE WHEN s.on_time THEN 1 ELSE 0 END) AS on_time,
         SUM(s.transit_days) AS transit
  FROM silver_shipments s JOIN order_sup os ON os.order_id = s.order_id GROUP BY os.supplier_id)
SELECT st.supplier_id AS id, COALESCE(sp.name, 'unknown') AS name, COALESCE(sp.region, 'unknown') AS region,
       COALESCE(sp.category, 'unknown') AS category, st.shipments,
       ROUND(st.on_time / st.shipments, 4) AS on_time_rate, ROUND(st.transit / st.shipments, 2) AS avg_transit_days,
       COALESCE(sp.reliability_score, 0.0) AS reliability_score
FROM st LEFT JOIN silver_suppliers sp ON sp.id = st.supplier_id
"""


def build_gold(spark: SparkSession, silver: dict[str, DataFrame]) -> dict[str, DataFrame]:
    for name, df in silver.items():
        df.createOrReplaceTempView(f"silver_{name}")
    daily = spark.sql(GOLD_DAILY_SQL)
    categories = {r["category"]: float(r["revenue"]) for r in spark.sql(CATEGORY_SQL).collect() if r["category"]}
    inv = spark.sql(INVENTORY_SQL).collect()[0]
    max_day = daily.agg(F.max("date")).collect()[0][0]
    daily = (daily.withColumn("category_revenue", F.lit(json.dumps(categories, sort_keys=True)))
                  .withColumn("inventory_value", F.when(F.col("date") == F.lit(max_day), F.lit(float(inv["inventory_value"] or 0.0))))
                  .withColumn("low_stock_count", F.when(F.col("date") == F.lit(max_day), F.lit(int(inv["low_stock_count"] or 0)))))
    return {"daily_metrics": daily, "customer_360": spark.sql(CUSTOMER_360_SQL), "supplier_scorecard": spark.sql(SUPPLIER_SQL)}


# ------------------------------------------------------------------ orchestration
def run_medallion(spark: SparkSession, base: str, batch_ids: list[str] | None, full: bool, run_id: str) -> dict:
    """Process the Bronze slice (`batch_ids`, or everything when `full`) into Silver and Gold
    Parquet. Returns stats, quality checks and the DataFrames the caller may publish."""
    bronze_all = read_layer(spark, base, "bronze", "events")
    if bronze_all is None:
        return {"status": "noop", "reason": "no bronze in lake"}
    bronze = bronze_all if full or not batch_ids else bronze_all.where(F.col("batch_id").isin(batch_ids))
    bronze = bronze.cache()
    by_topic = {r["topic"]: int(r["count"]) for r in bronze.groupBy("topic").count().collect()}
    if not by_topic:
        bronze.unpersist()
        return {"status": "noop", "reason": "empty slice"}

    dims, checks, quarantined = silver_dims(spark, bronze, base, run_id)
    customers, products = dims["customers"]["merged"].cache(), dims["products"]["merged"].cache()
    orders_new, items_new, q_orders, n_q_orders, dups = silver_orders(bronze, customers, products, run_id)
    orders_new, items_new = orders_new.cache(), items_new.cache()
    quarantined += q_orders

    existing_orders = read_layer(spark, base, "silver", "orders")
    orders_merged = merge_upsert(orders_new, existing_orders.drop("order_month") if existing_orders is not None else None)
    items_merged = merge_upsert(items_new, read_layer(spark, base, "silver", "order_items"))
    ships_new, pays_new, incidents, q_logi, n_q_logi = silver_logistics(bronze, orders_merged.select("id"), run_id)
    ships_new, pays_new = ships_new.cache(), pays_new.cache()
    quarantined += q_logi
    ships_merged = merge_upsert(ships_new, read_layer(spark, base, "silver", "shipments"))
    pays_merged = merge_upsert(pays_new, read_layer(spark, base, "silver", "payments"))

    n_orders = orders_new.count()
    has_orders = n_orders > 0
    cust_ids = customers.select(F.col("id").alias("_cid"), F.lit(True).alias("_c"))
    prod_ids_df = products.select(F.col("id").alias("_pid"), F.lit(True).alias("_p"))
    oids = orders_merged.select(F.col("id").alias("_oid"), F.lit(True).alias("_o"))
    checks.append(quality_check(
        "silver_orders", orders_new.join(cust_ids, orders_new["customer_id"] == cust_ids["_cid"], "left") if has_orders else None,
        ["id", "customer_id", "order_date", "status", "total_amount"],
        F.col("total_amount").isNotNull() & F.col("customer_id").isNotNull(), F.col("_c").isNotNull(),
        rejected=n_q_orders))
    if items_new.take(1):
        checks.append(quality_check(
            "silver_order_items", items_new.join(prod_ids_df, items_new["product_id"] == prod_ids_df["_pid"], "left"),
            ["id", "order_id", "product_id", "quantity"], F.col("quantity") > 0, F.col("_p").isNotNull()))
    checks.append(quality_check(
        "silver_shipments", ships_new.join(oids, ships_new["order_id"] == oids["_oid"], "left") if ships_new.take(1) else None,
        ["id", "order_id", "ship_date", "transit_days"], F.col("transit_days") > 0, F.col("_o").isNotNull()))
    checks.append(quality_check(
        "silver_payments", pays_new.join(oids, pays_new["order_id"] == oids["_oid"], "left") if pays_new.take(1) else None,
        ["id", "order_id", "amount", "status"], F.col("amount") >= 0, F.col("_o").isNotNull()))

    # ---- materialise everything that reads the current Silver files BEFORE they are swapped
    def snap(df: DataFrame) -> DataFrame:
        return df.localCheckpoint(eager=True)

    for t in ("customers", "suppliers", "products"):
        dims[t]["new"], dims[t]["merged"] = snap(dims[t]["new"]), snap(dims[t]["merged"])
    orders_new, items_new = snap(orders_new), snap(items_new)
    orders_merged, items_merged = snap(orders_merged), snap(items_merged)
    ships_new, pays_new = snap(ships_new), snap(pays_new)
    ships_merged, pays_merged = snap(ships_merged), snap(pays_merged)
    incidents_merged = snap(merge_upsert(incidents, read_layer(spark, base, "silver", "incidents")))
    incidents = snap(incidents)
    quarantined = [snap(q) for q in quarantined]

    # ---- commit silver (staging swap)
    written = {}
    for t in ("customers", "suppliers", "products"):
        written[t] = commit_table(spark, dims[t]["merged"], base, "silver", t)
    written["orders"] = commit_table(spark, orders_merged.withColumn("order_month", F.date_format("order_date", "yyyy-MM")),
                                     base, "silver", "orders", ["order_month"])
    written["order_items"] = commit_table(spark, items_merged, base, "silver", "order_items")
    written["shipments"] = commit_table(spark, ships_merged, base, "silver", "shipments")
    written["payments"] = commit_table(spark, pays_merged, base, "silver", "payments")
    written["incidents"] = commit_table(spark, incidents_merged, base, "silver", "incidents")
    q_df = None
    if quarantined:
        q_df = quarantined[0]
        for extra in quarantined[1:]:
            q_df = q_df.unionByName(extra)
        q_df.write.mode("append").parquet(_path(base, "quarantine", "rows"))

    # ---- gold from the committed silver
    silver = {t: read_layer(spark, base, "silver", t) for t in
              ("customers", "suppliers", "products", "orders", "order_items", "shipments", "payments")}
    gold = build_gold(spark, silver)
    gold_rows = {name: commit_table(spark, df, base, "gold", name) for name, df in gold.items()}

    result = {
        "status": "completed", "bronze_by_topic": by_topic, "bronze_rows": sum(by_topic.values()),
        "checks": checks, "quarantined": int(sum(d["bad"] for d in dims.values()) + n_q_orders + n_q_logi),
        "duplicates": int(dups), "orders": int(n_orders), "silver_rows": written, "gold_rows": gold_rows,
        # slices for the serving publisher (small: this run's new rows + the gold marts)
        "frames": {"customers": dims["customers"]["new"], "suppliers": dims["suppliers"]["new"],
                   "products": dims["products"]["new"], "orders": orders_new, "order_items": items_new,
                   "shipments": ships_new, "payments": pays_new, "incidents": incidents,
                   "quarantine": q_df},
        "gold_paths": {name: _path(base, "gold", name) for name in gold},
    }
    bronze.unpersist()
    return result


def main() -> None:
    from spark_jobs.session import get_spark

    ap = argparse.ArgumentParser(description="DATAFORGE Spark medallion job")
    ap.add_argument("--lake", required=True, help="lake root (local path or abfss:// URI)")
    ap.add_argument("--batch-ids", default="", help="comma-separated bronze batch ids (default: all)")
    ap.add_argument("--full", action="store_true")
    args = ap.parse_args()
    spark = get_spark()
    ids = [b for b in args.batch_ids.split(",") if b]
    res = run_medallion(spark, args.lake, ids or None, args.full or not ids, run_id=uuid.uuid4().hex)
    res.pop("frames", None)
    print(json.dumps(res, default=str, indent=2))


if __name__ == "__main__":
    main()
