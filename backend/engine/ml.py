"""Self-Evolving Machine Learning Laboratory.

Real models implemented on numpy/pandas — no black boxes, no mocked metrics:
- forecasting: damped Holt trend + weekly seasonality, backtested on a holdout
- regression: OLS least squares (order value)
- classification: logistic regression via gradient descent with class weighting
- clustering: k-means++ (customer RFM segmentation)
- anomaly detection: robust z-scores (median/MAD)
Every trained model stores a feature-distribution snapshot; drift monitoring
computes PSI of live data vs that snapshot (data drift) and mean prediction
shift (model drift). PSI > 0.25 ⇒ drifted, > 0.1 ⇒ watch.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

from lib.db import db
from lib.dates import today_iso

logger = logging.getLogger(__name__)

DRIFT_WATCH = 0.10
DRIFT_ALERT = 0.25


# ------------------------------------------------------------------ primitives
def _auc(y: np.ndarray, p: np.ndarray) -> float:
    order = np.argsort(p)
    y = y[order]
    n_pos = y.sum()
    n_neg = len(y) - n_pos
    if n_pos == 0 or n_neg == 0:
        return 0.5
    ranks = np.arange(1, len(y) + 1)
    return float((ranks[y == 1].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


def fit_linear(X: np.ndarray, y: np.ndarray) -> tuple[np.ndarray, float]:
    Xb = np.hstack([np.ones((len(X), 1)), X])
    w, *_ = np.linalg.lstsq(Xb, y, rcond=None)
    pred = Xb @ w
    ss_res = float(((y - pred) ** 2).sum())
    ss_tot = float(((y - y.mean()) ** 2).sum()) or 1e-9
    return w, 1 - ss_res / ss_tot


def fit_logistic(X: np.ndarray, y: np.ndarray, epochs: int = 500, lr: float = 0.3) -> np.ndarray:
    Xb = np.hstack([np.ones((len(X), 1)), X])
    pos_w = len(y) / max(1, 2 * y.sum())
    neg_w = len(y) / max(1, 2 * (len(y) - y.sum()))
    sw = np.where(y == 1, pos_w, neg_w)
    w = np.zeros(Xb.shape[1])
    for _ in range(epochs):
        z = Xb @ w
        p = 1 / (1 + np.exp(-np.clip(z, -30, 30)))
        grad = Xb.T @ (sw * (p - y)) / len(y) + 1e-3 * w
        w -= lr * grad
    return w


def kmeans(X: np.ndarray, k: int, seed: int = 7, iters: int = 30) -> tuple[np.ndarray, float]:
    rng = np.random.default_rng(seed)
    centers = [X[rng.integers(len(X))]]
    for _ in range(k - 1):
        d2 = np.min(((X[:, None, :] - np.array(centers)[None]) ** 2).sum(-1), axis=1)
        centers.append(X[rng.choice(len(X), p=d2 / (d2.sum() or 1.0))])
    C = np.array(centers)
    labels = np.zeros(len(X), dtype=int)
    for _ in range(iters):
        d2 = ((X[:, None, :] - C[None]) ** 2).sum(-1)
        new = d2.argmin(1)
        if (new == labels).all():
            break
        labels = new
        for j in range(k):
            pts = X[labels == j]
            if len(pts):
                C[j] = pts.mean(0)
    inertia = float(((X - C[labels]) ** 2).sum())
    return labels, inertia


def silhouette_sampled(X: np.ndarray, labels: np.ndarray, n: int = 400) -> float:
    if len(set(labels)) < 2:
        return 0.0
    rng = np.random.default_rng(3)
    idx = rng.choice(len(X), size=min(n, len(X)), replace=False)
    Xs, ls = X[idx], labels[idx]
    dists = np.sqrt(((Xs[:, None, :] - Xs[None]) ** 2).sum(-1))
    scores = []
    for i in range(len(Xs)):
        own = ls == ls[i]
        if own.sum() <= 1:
            continue
        a = dists[i, own].sum() / (own.sum() - 1)
        b = min(dists[i, ls == other].mean() for other in set(ls) if other != ls[i])
        scores.append((b - a) / max(a, b))
    return round(float(np.mean(scores)), 4) if scores else 0.0


def ets_forecast(series: np.ndarray, horizon: int, phi: float = 0.95) -> tuple[np.ndarray, np.ndarray]:
    """Damped-trend Holt with multiplicative weekly seasonality. Returns (fitted_in_sample, forecast)."""
    n = len(series)
    level, trend = series[0], series[1] - series[0] if n > 1 else 0.0
    alpha, beta = 0.35, 0.08
    fitted = np.empty(n)
    for t in range(n):
        fitted[t] = level + trend
        prev_level = level
        level = alpha * series[t] + (1 - alpha) * (level + phi * trend)
        trend = beta * (level - prev_level) + (1 - beta) * phi * trend
    season = np.ones(7)
    if n >= 21:
        base = max(1e-9, series.mean())
        for wd in range(7):
            vals = series[wd::7]
            if len(vals):
                season[wd] = float(np.clip(vals.mean() / base, 0.5, 1.6))
    forecast = np.array([max(0.0, (level + phi ** (i + 1) * trend)) * season[(n + i) % 7]
                         for i in range(horizon)])
    return fitted, forecast


def psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    """Population Stability Index between two samples."""
    edges = np.unique(np.quantile(expected, np.linspace(0, 1, bins + 1)))
    if len(edges) < 3:
        return 0.0
    e_hist = np.histogram(expected, bins=edges)[0] / max(1, len(expected))
    a_hist = np.histogram(actual, bins=edges)[0] / max(1, len(actual))
    e_hist = np.clip(e_hist, 1e-4, None)
    a_hist = np.clip(a_hist, 1e-4, None)
    return round(float(((a_hist - e_hist) * np.log(a_hist / e_hist)).sum()), 4)


def _profile(values: dict[str, np.ndarray]) -> dict:
    """Training-time distribution snapshot. Discrete features (≤12 distinct values)
    store category frequencies; continuous ones store quantile-bin fractions."""
    out = {}
    for name, v in values.items():
        v = np.asarray(v, dtype=float)
        v = v[~np.isnan(v)]
        if not len(v):
            continue
        uniq = np.unique(v)
        if len(uniq) <= 12:
            out[name] = {"kind": "discrete",
                         "freqs": {str(float(u)): float((v == u).mean()) for u in uniq},
                         "mean": float(v.mean())}
        else:
            edges = np.unique(np.quantile(v, np.linspace(0, 1, 11))).tolist()
            fracs = (np.histogram(v, bins=edges)[0] / len(v)).tolist()
            out[name] = {"kind": "continuous", "edges": edges, "fracs": fracs,
                         "mean": float(v.mean()), "std": float(v.std())}
    return out


def _categorical_profile(series: pd.Series) -> dict:
    counts = series.fillna("unknown").astype(str).value_counts(normalize=True)
    return {"kind": "categorical", "freqs": {k: float(v) for k, v in counts.items()}}


def psi_against(profile: dict, live: np.ndarray | pd.Series) -> float | None:
    """PSI of live values vs a stored training profile entry."""
    eps = 1e-4
    if profile.get("kind") in ("discrete", "categorical"):
        if profile["kind"] == "categorical":
            live_s = pd.Series(live).fillna("unknown").astype(str)
        else:
            live_s = pd.Series(np.asarray(live, dtype=float)).map(lambda x: str(float(x)))
        if not len(live_s):
            return None
        live_f = live_s.value_counts(normalize=True).to_dict()
        keys = set(profile["freqs"]) | set(live_f)
        total = 0.0
        for k in keys:
            e = max(eps, profile["freqs"].get(k, 0.0))
            a = max(eps, live_f.get(k, 0.0))
            total += (a - e) * np.log(a / e)
        return round(float(total), 4)
    edges = np.array(profile["edges"])
    if len(edges) < 3:
        return None
    v = np.asarray(live, dtype=float)
    v = v[~np.isnan(v)]
    if not len(v):
        return None
    v = np.clip(v, edges[0], edges[-1])
    actual = np.clip(np.histogram(v, bins=edges)[0] / len(v), eps, None)
    expected = np.clip(np.array(profile["fracs"]), eps, None)
    return round(float(((actual - expected) * np.log(actual / expected)).sum()), 4)


ORDER_DRIFT_FEATURES = ("units", "item_count", "discount_rate", "dow", "total_amount")
ORDER_DRIFT_CATS = ("region", "channel", "segment")


def _orders_profile(df: pd.DataFrame) -> dict:
    prof = _profile({c: df[c].to_numpy(dtype=float) for c in ORDER_DRIFT_FEATURES})
    for c in ORDER_DRIFT_CATS:
        if c in df:
            prof[c] = _categorical_profile(df[c])
    return prof


# ------------------------------------------------------------------ feature builders
async def _orders_features(limit: int = 20000, only_recent_days: int | None = None) -> pd.DataFrame:
    query = {}
    if only_recent_days:
        cutoff = datetime.now(timezone.utc) - timedelta(days=only_recent_days)
        query = {"order_date": {"$gte": cutoff}}
    rows = await db.silver_orders.find(query).sort("order_date", -1).limit(limit).to_list(limit)
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame([_clean(r) for r in rows])
    df["order_date"] = pd.to_datetime(df["order_date"], utc=True)
    df["dow"] = df["order_date"].dt.weekday
    df["month"] = df["order_date"].dt.month
    for col, default in (("units", 1), ("item_count", 1), ("discount_rate", 0.0), ("total_amount", 0.0)):
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(default)
    for col in ("region", "channel", "status"):
        df[col] = df[col].fillna("unknown")
    seg_of = {c["id"]: c.get("segment", "unknown") async for c in
              db.silver_customers.find({"id": {"$in": list(df["customer_id"].dropna().unique())}},
                                       {"id": 1, "segment": 1})}
    df["segment"] = df["customer_id"].map(seg_of).fillna("unknown")
    return df


def _clean(r: dict) -> dict:
    return {k: v for k, v in r.items() if not k.startswith("_")}


def _encode(df: pd.DataFrame, cats: dict[str, list[str]]) -> tuple[np.ndarray, list[str]]:
    """Numeric features (standardized) + one-hot categoricals (first level dropped)."""
    parts, names = [], []
    for col in ("units", "item_count", "discount_rate", "dow"):
        v = df[col].to_numpy(dtype=float)
        parts.append(((v - v.mean()) / (v.std() + 1e-9)).reshape(-1, 1))
        names.append(col)
    for col in ("region", "channel", "segment"):
        if col not in df or col not in cats:
            continue
        for c in cats[col][1:]:
            parts.append((df[col] == c).to_numpy(dtype=float).reshape(-1, 1))
            names.append(f"{col}={c}")
    return np.hstack(parts), names


async def _category_maps() -> dict[str, list[str]]:
    regions = sorted((await db.silver_orders.distinct("region"))[:12])
    channels = sorted((await db.silver_orders.distinct("channel"))[:8])
    segments = sorted((await db.silver_customers.distinct("segment"))[:8])
    return {"region": regions or ["unknown"], "channel": channels or ["unknown"],
            "segment": segments or ["unknown"]}


# ------------------------------------------------------------------ training tasks
async def train_task(task: str) -> dict:
    tasks = {
        "revenue_forecast": _train_forecast,
        "order_value_regressor": _train_regressor,
        "cancellation_classifier": _train_classifier,
        "customer_segmenter": _train_segmenter,
        "order_anomaly_detector": _train_anomaly,
    }
    if task not in tasks:
        raise ValueError(f"unknown task: {task}")
    model = await tasks[task]()
    prev = await db.ml_models.find_one({"task": task, "status": {"$ne": "superseded"}}, sort=[("trained_at", -1)])
    if prev:
        model["version"] = int(prev.get("version", 1)) + 1
        model["previous_metrics"] = prev.get("metrics")
        await db.ml_models.update_many({"task": task, "status": {"$ne": "superseded"}},
                                       {"$set": {"status": "superseded"}})
    await db.ml_models.update_one({"id": model["id"]}, {"$set": model}, upsert=True)
    return model


async def _train_forecast() -> dict:
    # completed days only: the in-progress current day (server-anchored) would bias the backtest
    days = await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}).sort("date", 1).to_list(100_000)
    series = np.array([float(d.get("revenue", 0)) for d in days])
    if len(series) < 21:
        raise ValueError("need ≥21 days of gold metrics")
    train, test = series[:-7], series[-7:]
    _, fc_test = ets_forecast(train, 7)  # true out-of-sample backtest on the last 7 days
    mae = float(np.abs(test - fc_test).mean())
    mape = float((np.abs(test - fc_test) / np.clip(test, 1, None)).mean() * 100)
    _, fc = ets_forecast(series, 14)
    last_date = datetime.fromisoformat(days[-1]["date"])
    predictions = [{"date": (last_date + timedelta(days=i + 1)).date().isoformat(),
                    "revenue": round(float(v), 2)} for i, v in enumerate(fc)]
    return _model_doc(
        name="Daily Revenue Forecast", task="revenue_forecast", algorithm="damped Holt ETS + weekly seasonality",
        metrics={"backtest_mae": round(mae, 2), "backtest_mape_pct": round(mape, 2), "window_days": len(series)},
        features=["daily_revenue_history"], predictions=predictions,
        trained_rows=len(series), profile=_profile({"daily_revenue": series[-56:]}),  # recent regime
    )


async def _train_regressor() -> dict:
    df = await _orders_features()
    if len(df) < 200:
        raise ValueError("need ≥200 silver orders")
    cats = await _category_maps()
    X, names = _encode(df, cats)
    y = df["total_amount"].to_numpy(dtype=float)
    n_test = max(50, len(df) // 5)
    w, r2 = fit_linear(X[:-n_test], y[:-n_test])
    Xb = np.hstack([np.ones((n_test, 1)), X[-n_test:]])
    pred = Xb @ w
    rmse = float(np.sqrt(((y[-n_test:] - pred) ** 2).mean()))
    mae = float(np.abs(y[-n_test:] - pred).mean())
    importance = sorted([{"feature": names[i], "weight": round(float(w[i + 1] * X[:, i].std() or 0), 3)}
                         for i in range(len(names))], key=lambda d: -abs(d["weight"]))[:8]
    return _model_doc(
        name="Order Value Regressor", task="order_value_regressor", algorithm="OLS linear regression",
        metrics={"r2_test": round(r2, 4), "rmse_test": round(rmse, 2), "mae_test": round(mae, 2)},
        features=["units", "item_count", "discount_rate", "dow"] + [f for f in names if "=" in f],
        predictions=[{"actual": round(float(y[-n_test:][i]), 2), "predicted": round(float(pred[i]), 2)}
                     for i in range(min(60, n_test))],
        trained_rows=len(df) - n_test, profile=_orders_profile(df),
    )


async def _train_classifier() -> dict:
    df = await _orders_features()
    if len(df) < 200:
        raise ValueError("need ≥200 silver orders")
    cats = await _category_maps()
    X, names = _encode(df, cats)
    y = (df["status"] == "cancelled").to_numpy(dtype=float)
    n_test = max(50, len(df) // 5)
    w = fit_logistic(X[:-n_test], y[:-n_test])
    Xb = np.hstack([np.ones((n_test, 1)), X[-n_test:]])
    p = 1 / (1 + np.exp(-np.clip(Xb @ w, -30, 30)))
    yhat = (p >= 0.5).astype(float)
    yt = y[-n_test:]
    tp = float(((yhat == 1) & (yt == 1)).sum())
    prec = tp / max(1, float((yhat == 1).sum()))
    rec = tp / max(1, float((yt == 1).sum()))
    return _model_doc(
        name="Cancellation Risk Classifier", task="cancellation_classifier", algorithm="logistic regression (class-weighted GD)",
        metrics={"accuracy_test": round(float((yhat == yt).mean()), 4), "precision": round(prec, 4),
                 "recall": round(rec, 4), "auc": round(_auc(yt, p), 4),
                 "positive_rate": round(float(y.mean()), 4)},
        features=["units", "item_count", "discount_rate", "dow"] + [f for f in names if "=" in f],
        predictions=[{"p_cancel": round(float(v), 4)} for v in p[:60]],
        trained_rows=len(df) - n_test, profile=_orders_profile(df),
    )


async def _train_segmenter() -> dict:
    custs = await db.gold_customer_360.find({}).to_list(1000)
    if len(custs) < 30:
        raise ValueError("need ≥30 customers in Customer-360")
    df = pd.DataFrame([_clean(c) for c in custs])
    df["revenue"] = pd.to_numeric(df["revenue"], errors="coerce").fillna(0)
    df["orders"] = pd.to_numeric(df["orders"], errors="coerce").fillna(0)
    df["last_order_date"] = pd.to_datetime(df["last_order_date"], utc=True, errors="coerce")
    now = pd.Timestamp(datetime.now(timezone.utc))
    df["recency_days"] = (now - df["last_order_date"]).dt.total_seconds() / 86400
    df["recency_days"] = df["recency_days"].fillna(999)
    X = np.hstack([
        np.log1p(df["revenue"].to_numpy(dtype=float)).reshape(-1, 1),
        df["orders"].to_numpy(dtype=float).reshape(-1, 1),
        df["recency_days"].to_numpy(dtype=float).reshape(-1, 1),
    ])
    Xn = (X - X.mean(0)) / (X.std(0) + 1e-9)
    labels, inertia = kmeans(Xn, k=4)
    sil = silhouette_sampled(Xn, labels)
    profiles = []
    order_by_rev = sorted(range(4), key=lambda j: -df["revenue"][labels == j].mean() if (labels == j).any() else 0)
    names_by_rank = ["VIPs", "Core repeat buyers", "Occasional buyers", "At-risk / lapsed"]
    for j in range(4):
        mask = labels == j
        if not mask.any():
            continue
        rank = order_by_rev.index(j)
        profiles.append({"cluster": int(j), "segment": names_by_rank[rank], "customers": int(mask.sum()),
                         "avg_revenue": round(float(df["revenue"][mask].mean()), 2),
                         "avg_orders": round(float(df["orders"][mask].mean()), 2),
                         "avg_recency_days": round(float(df["recency_days"][mask].mean()), 1)})
    return _model_doc(
        name="Customer Segmenter", task="customer_segmenter", algorithm="k-means++ (k=4) on RFM",
        metrics={"inertia": round(inertia, 2), "silhouette": sil, "clusters": len(profiles)},
        features=["log_revenue", "orders", "recency_days"],
        predictions=[{"customer_id": custs[i].get("customer_id"), "segment": next(
            (p["segment"] for p in profiles if p["cluster"] == int(labels[i])), "n/a")}
            for i in range(min(50, len(custs)))],
        trained_rows=len(df), profile=_profile({"log_revenue": X[:, 0], "orders": X[:, 1], "recency_days": X[:, 2]}),
        extra={"segments": profiles},
    )


async def _train_anomaly() -> dict:
    df = await _orders_features(only_recent_days=90)
    if len(df) < 100:
        raise ValueError("need ≥100 silver orders in the last 90 days")
    totals = df["total_amount"].to_numpy(dtype=float)
    logt = np.log1p(np.clip(totals, 0, None))  # order values are lognormal → score in log space
    med = float(np.median(logt))
    mad = float(np.median(np.abs(logt - med))) * 1.4826 or 1e-9
    z = (logt - med) / mad
    flagged = z[np.abs(z) >= 3.0]
    top_idx = np.argsort(-np.abs(z))[:10]
    return _model_doc(
        name="Order Anomaly Detector", task="order_anomaly_detector", algorithm="robust z-score (median/MAD)",
        metrics={"flagged_pct": round(len(flagged) / len(totals) * 100, 3), "median_total": round(float(np.expm1(med)), 2),
                 "threshold": 3.0, "flagged_count": int(len(flagged)), "space": "log1p(total)"},
        features=["total_amount"],
        predictions=[{"order_id": df["id"].iloc[int(i)], "total": round(float(totals[int(i)]), 2),
                      "z": round(float(z[int(i)]), 2)} for i in top_idx],
        trained_rows=len(df), profile=_orders_profile(df),
    )


def _model_doc(name: str, task: str, algorithm: str, metrics: dict, features: list[str],
               predictions: list, trained_rows: int, profile: dict, extra: dict | None = None) -> dict:
    return {
        "id": str(uuid.uuid4()), "name": name, "task": task, "algorithm": algorithm,
        "version": 1, "status": "healthy", "metrics": metrics, "features": features,
        "predictions": predictions[:60], "extra": extra or {},
        "training_profile": profile,
        "trained_on": {"rows": trained_rows, "at": datetime.now(timezone.utc).isoformat()},
        "trained_at": datetime.now(timezone.utc), "drift_latest": None,
    }


# ------------------------------------------------------------------ drift
async def compute_drift(model_id: str) -> dict:
    model = await db.ml_models.find_one({"id": model_id})
    if not model:
        raise ValueError("model not found")
    profile = model.get("training_profile") or {}
    if not profile:
        raise ValueError("model has no training profile to compare against")

    psi_by_feature: dict[str, float] = {}
    if model["task"] in ("order_value_regressor", "cancellation_classifier", "order_anomaly_detector"):
        df = await _orders_features(only_recent_days=7)
        if len(df):
            for n in ORDER_DRIFT_FEATURES + ORDER_DRIFT_CATS:
                if n in profile and n in df:
                    val = psi_against(profile[n], df[n] if profile[n]["kind"] == "categorical"
                                      else df[n].to_numpy(dtype=float))
                    if val is not None:
                        psi_by_feature[n] = val
    else:
        days = await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}).sort("date", -1).limit(7).to_list(7)
        if model["task"] == "revenue_forecast" and days and "daily_revenue" in profile:
            # 7 daily points are too few for PSI: use the mean shift in training-σ units,
            # scaled so 1σ ↔ watch (0.10) and 2.5σ ↔ alert (0.25)
            vals = np.array([float(d.get("revenue", 0)) for d in days])
            mu, sd = profile["daily_revenue"]["mean"], profile["daily_revenue"].get("std") or 1.0
            sigma_shift = abs(float(vals.mean()) - mu) / max(1e-9, sd)
            psi_by_feature["daily_revenue_sigma_shift_x0.1"] = round(sigma_shift * 0.1, 4)
        elif model["task"] == "customer_segmenter" and "log_revenue" in profile:
            custs = await db.gold_customer_360.find({}).to_list(1000)  # same population as training
            if custs:
                rev = np.log1p(np.array([float(c.get("revenue", 0)) for c in custs]))
                val = psi_against(profile["log_revenue"], rev)
                if val is not None:
                    psi_by_feature["log_revenue"] = val

    # model drift: shift of the live mean prediction target vs training (where defined)
    prediction_shift = None
    if model["task"] == "cancellation_classifier":
        recent = await _orders_features(only_recent_days=7)
        if len(recent):
            live_rate = float((recent["status"] == "cancelled").mean())
            prediction_shift = round(live_rate - float(model["metrics"].get("positive_rate", 0)), 4)

    overall = round(max(psi_by_feature.values()), 4) if psi_by_feature else 0.0
    status = "drifted" if overall > DRIFT_ALERT else ("watch" if overall > DRIFT_WATCH else "healthy")
    doc = {
        "id": str(uuid.uuid4()), "model_id": model_id, "at": datetime.now(timezone.utc),
        "psi_by_feature": psi_by_feature, "overall_psi": overall, "status": status,
        "prediction_shift": prediction_shift,
        "thresholds": {"watch": DRIFT_WATCH, "alert": DRIFT_ALERT},
    }
    await db.ml_drift.insert_one(dict(doc))  # copy: keep _id out of drift_latest/response
    await db.ml_models.update_one({"id": model_id}, {"$set": {"drift_latest": doc, "status": status}})
    return doc


async def list_models(include_superseded: bool = False) -> list[dict]:
    query = {} if include_superseded else {"status": {"$ne": "superseded"}}
    return await db.ml_models.find(query).sort("trained_at", -1).to_list(100)


async def list_drift(limit: int = 50) -> list[dict]:
    return await db.ml_drift.find({}).sort("at", -1).limit(limit).to_list(limit)
