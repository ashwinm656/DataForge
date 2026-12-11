"""Feature engineering → lake `features/` layer (the platform's feature store).

Three feature sets, all computed from real Silver/Gold data:

* `order_features`    one row per order. Point-in-time correct: customer history
                      features use only orders strictly BEFORE the current one
                      (no target leakage). Labels: `is_cancelled`, `order_value`.
* `customer_features` RFM + behaviour per customer (as of the build time).
* `daily_features`    daily revenue with lags, rolling stats and calendar terms.

Metadata (columns, row counts, null rates, build time) is kept in Mongo `feature_sets`
so the UI and the AI agent can describe what exists.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from lib.db import db
from lib.dates import today_iso
from lib.settings import get_settings

logger = logging.getLogger(__name__)

ORDER_NUMERIC = ["units", "item_count", "discount_rate", "hour", "dow", "month", "is_weekend",
                 "basket_categories", "max_unit_price", "avg_unit_price",
                 "cust_prior_orders", "cust_prior_cancel_rate", "cust_prior_avg_value",
                 "cust_days_since_prev", "cust_tenure_days"]
ORDER_CATEGORICAL = ["channel", "region", "segment"]


# ------------------------------------------------------------------ loading
async def load_silver(table: str, columns: list[str] | None = None) -> pd.DataFrame:
    """Silver table as a DataFrame: from the Parquet lake when present (columnar, fast),
    otherwise from the Mongo serving collection."""
    from engine import lake

    if get_settings().lake_enabled and await asyncio.to_thread(lake.table_exists, "silver", table):
        df = await asyncio.to_thread(lake.read_table, "silver", table, columns)
        if not df.empty:
            return df
    proj = {c: 1 for c in columns} if columns else {}
    proj["_id"] = 0
    rows = await db[f"silver_{table}"].find({}, proj).to_list(None)
    return pd.DataFrame(rows)


async def orders_frame() -> pd.DataFrame:
    """Orders enriched with customer segment and basket composition."""
    orders = await load_silver("orders", ["id", "customer_id", "order_date", "status", "channel", "region",
                                          "item_count", "units", "total_amount", "discount_rate"])
    if orders.empty:
        return orders
    customers = await load_silver("customers", ["id", "segment", "signup_date"])
    items = await load_silver("order_items", ["order_id", "product_id", "quantity", "unit_price"])
    products = await load_silver("products", ["id", "category"])
    orders["order_date"] = pd.to_datetime(orders["order_date"], utc=True)
    for col, default in (("units", 1), ("item_count", 1), ("discount_rate", 0.0), ("total_amount", 0.0)):
        orders[col] = pd.to_numeric(orders[col], errors="coerce").fillna(default)
    for col in ("channel", "region", "status"):
        orders[col] = orders[col].fillna("unknown").astype(str)
    cust = customers.rename(columns={"id": "customer_id"})
    cust["signup_date"] = pd.to_datetime(cust.get("signup_date"), utc=True, errors="coerce")
    orders = orders.merge(cust, on="customer_id", how="left")
    orders["segment"] = orders["segment"].fillna("unknown").astype(str)
    if not items.empty:
        items = items.merge(products.rename(columns={"id": "product_id"}), on="product_id", how="left")
        items["unit_price"] = pd.to_numeric(items["unit_price"], errors="coerce")
        basket = items.groupby("order_id").agg(basket_categories=("category", "nunique"),
                                               max_unit_price=("unit_price", "max"),
                                               avg_unit_price=("unit_price", "mean")).reset_index()
        orders = orders.merge(basket.rename(columns={"order_id": "id"}), on="id", how="left")
    for col in ("basket_categories", "max_unit_price", "avg_unit_price"):
        if col not in orders:
            orders[col] = 0.0
        orders[col] = orders[col].fillna(0.0)
    return orders.sort_values(["order_date", "id"]).reset_index(drop=True)


# ------------------------------------------------------------------ builders (pure)
def build_order_features(orders: pd.DataFrame) -> pd.DataFrame:
    df = orders.sort_values(["customer_id", "order_date", "id"]).copy()
    df["is_cancelled"] = (df["status"] == "cancelled").astype(int)
    df["order_value"] = df["total_amount"].astype(float)
    df["hour"] = df["order_date"].dt.hour
    df["dow"] = df["order_date"].dt.weekday
    df["month"] = df["order_date"].dt.month
    df["is_weekend"] = (df["dow"] >= 5).astype(int)
    g = df.groupby("customer_id", sort=False)
    # point-in-time customer history: cumulative stats shifted by one order (strictly before)
    df["cust_prior_orders"] = g.cumcount()
    prior_cancels = g["is_cancelled"].cumsum() - df["is_cancelled"]
    df["cust_prior_cancel_rate"] = np.where(df["cust_prior_orders"] > 0, prior_cancels / df["cust_prior_orders"].clip(lower=1), np.nan)
    prior_value = g["order_value"].cumsum() - df["order_value"]
    df["cust_prior_avg_value"] = np.where(df["cust_prior_orders"] > 0, prior_value / df["cust_prior_orders"].clip(lower=1), np.nan)
    df["cust_days_since_prev"] = g["order_date"].diff().dt.total_seconds() / 86400
    tenure_from = df["signup_date"] if "signup_date" in df else pd.Series(pd.NaT, index=df.index)
    df["cust_tenure_days"] = ((df["order_date"] - pd.to_datetime(tenure_from, utc=True)).dt.total_seconds() / 86400).clip(lower=0)
    # explicit missing-history encoding: first orders get the population prior, flagged
    df["is_first_order"] = (df["cust_prior_orders"] == 0).astype(int)
    df["cust_prior_cancel_rate"] = df["cust_prior_cancel_rate"].fillna(df["is_cancelled"].mean())
    df["cust_prior_avg_value"] = df["cust_prior_avg_value"].fillna(df["order_value"].median())
    df["cust_days_since_prev"] = df["cust_days_since_prev"].fillna(-1)
    df["cust_tenure_days"] = df["cust_tenure_days"].fillna(0)
    keep = ["id", "customer_id", "order_date"] + ORDER_NUMERIC + ["is_first_order"] + ORDER_CATEGORICAL + ["is_cancelled", "order_value"]
    return df[keep].sort_values(["order_date", "id"]).reset_index(drop=True)


def build_customer_features(orders: pd.DataFrame, as_of: datetime | None = None) -> pd.DataFrame:
    as_of = pd.Timestamp(as_of or datetime.now(timezone.utc))
    o = orders.copy()
    o["billable"] = ~o["status"].isin(["cancelled", "unknown"])
    o["value"] = np.where(o["billable"], o["total_amount"], 0.0)
    g = o.groupby("customer_id")
    out = pd.DataFrame({
        "orders": g.size(),
        "billable_orders": g["billable"].sum(),
        "monetary": g["value"].sum(),
        "first_order": g["order_date"].min(),
        "last_order": g["order_date"].max(),
        "cancel_rate": g["status"].apply(lambda s: float((s == "cancelled").mean())),
        "return_rate": g["status"].apply(lambda s: float((s == "returned").mean())),
        "avg_discount": g["discount_rate"].mean(),
        "avg_units": g["units"].mean(),
        "web_share": g["channel"].apply(lambda s: float((s == "web").mean())),
        "mobile_share": g["channel"].apply(lambda s: float((s == "mobile").mean())),
        "categories": g["basket_categories"].max(),
        "segment": g["segment"].first(),
        "region": g["region"].first(),
    }).reset_index()
    out["recency_days"] = (as_of - out["last_order"]).dt.total_seconds() / 86400
    out["tenure_days"] = (as_of - out["first_order"]).dt.total_seconds() / 86400
    out["aov"] = np.where(out["billable_orders"] > 0, out["monetary"] / out["billable_orders"].clip(lower=1), 0.0)
    span = (out["last_order"] - out["first_order"]).dt.total_seconds() / 86400
    out["avg_days_between_orders"] = np.where(out["orders"] > 1, span / (out["orders"] - 1).clip(lower=1), np.nan)
    for col, q in (("recency_days", "r_score"), ("orders", "f_score"), ("monetary", "m_score")):
        ranks = out[col].rank(method="first", ascending=(col != "recency_days"))
        out[q] = pd.qcut(ranks, 5, labels=False, duplicates="drop") + 1 if len(out) >= 5 else 3
    return out


def build_daily_features(daily: pd.DataFrame) -> pd.DataFrame:
    d = daily.sort_values("date").copy()
    d["date"] = pd.to_datetime(d["date"])
    s = d["revenue"].astype(float)
    for lag in (1, 7, 14, 28):
        d[f"revenue_lag_{lag}"] = s.shift(lag)
    for win in (7, 28):
        d[f"revenue_roll_mean_{win}"] = s.shift(1).rolling(win, min_periods=max(2, win // 2)).mean()
        d[f"revenue_roll_std_{win}"] = s.shift(1).rolling(win, min_periods=max(2, win // 2)).std()
    d["dow"] = d["date"].dt.weekday
    d["is_weekend"] = (d["dow"] >= 5).astype(int)
    d["month"] = d["date"].dt.month
    doy = d["date"].dt.dayofyear
    d["doy_sin"], d["doy_cos"] = np.sin(2 * np.pi * doy / 365.25), np.cos(2 * np.pi * doy / 365.25)
    d["date"] = d["date"].dt.date.astype(str)
    return d


# ------------------------------------------------------------------ orchestration
def _summary(df: pd.DataFrame) -> list[dict]:
    out = []
    for c in df.columns:
        s = df[c]
        item = {"name": c, "dtype": str(s.dtype), "null_pct": round(float(s.isna().mean() * 100), 2)}
        if pd.api.types.is_numeric_dtype(s) and not pd.api.types.is_bool_dtype(s):
            item.update(mean=None if s.dropna().empty else round(float(s.mean()), 4),
                        std=None if s.dropna().empty else round(float(s.std()), 4))
        out.append(item)
    return out


async def build_all() -> dict:
    """Build every feature set, write to the lake and record metadata."""
    from engine import lake

    orders = await orders_frame()
    if len(orders) < 50:
        raise ValueError("need at least 50 silver orders to build features")
    daily_rows = await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}, {"_id": 0, "date": 1, "revenue": 1,
                                                                                    "orders_total": 1}).to_list(None)
    sets = {
        "order_features": await asyncio.to_thread(build_order_features, orders),
        "customer_features": await asyncio.to_thread(build_customer_features, orders),
        "daily_features": await asyncio.to_thread(build_daily_features, pd.DataFrame(daily_rows)) if daily_rows else pd.DataFrame(),
    }
    now = datetime.now(timezone.utc)
    meta = []
    for name, df in sets.items():
        if get_settings().lake_enabled and not df.empty:
            await asyncio.to_thread(lake.write_table, "features", name, df)
        doc = {"id": name, "name": name, "rows": int(len(df)), "columns": _summary(df), "built_at": now,
               "storage": f"lake/features/{name}" if get_settings().lake_enabled else "in-memory"}
        await db.feature_sets.replace_one({"id": name}, doc, upsert=True)
        meta.append({k: doc[k] for k in ("name", "rows", "built_at", "storage")} | {"columns": len(doc["columns"])})
    return {"feature_sets": meta}


async def get_order_features() -> pd.DataFrame:
    """Order features for training (rebuilt from Silver so they are never stale)."""
    orders = await orders_frame()
    return await asyncio.to_thread(build_order_features, orders) if not orders.empty else orders


async def list_feature_sets() -> list[dict]:
    return await db.feature_sets.find({}, {"_id": 0}).to_list(20)
