"""MLOps: model comparison, MLflow tracking + registry, promotion and monitoring.

For each task several candidates are trained on the SAME time-ordered split
(train = older orders/days, test = the most recent), including the platform's
original numpy baseline, so the comparison is fair:

    cancellation     LogReg(numpy baseline) · LogisticRegression · RandomForest · HistGradientBoosting · XGBoost
    order_value      OLS(numpy baseline) · Ridge · RandomForest · HistGradientBoosting · XGBoost
    revenue_forecast Holt ETS(baseline) · seasonal naive · Holt-Winters · SARIMAX · XGBoost(lags) — rolling-origin backtest

Every candidate is an MLflow (nested) run with params, metrics and time-series CV
scores; the champion is logged as a model, registered as `dataforge-<task>` and given
the `champion` alias. It is promoted into the platform registry (`ml_models`, used by
the ML Lab, drift checks and agents) only when it beats the baseline on the test set.

Monitoring: `monitor(task)` scores the registered champion on orders that arrived
after its training cutoff (labels are known once orders settle), compares live vs.
test metrics (model drift) and runs KS + PSI per feature (data drift).
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd

from lib.db import db
from lib.dates import today_iso
from lib.settings import get_settings
from engine import ml
from engine.features import ORDER_CATEGORICAL, ORDER_NUMERIC, get_order_features

logger = logging.getLogger(__name__)

TASKS = ("cancellation", "order_value", "revenue_forecast")
PLATFORM_TASK = {"cancellation": "cancellation_classifier", "order_value": "order_value_regressor",
                 "revenue_forecast": "revenue_forecast"}
PRIMARY = {"cancellation": ("roc_auc", "max"), "order_value": ("rmse", "min"), "revenue_forecast": ("mape_pct", "min")}
FEATURES = ORDER_NUMERIC + ["is_first_order"]
MAX_TRAIN_ROWS = 60_000
# Features that grow with time by construction (customer history accumulates): their PSI is
# reported but does not drive the drift status, or every model would look "drifted".
TIME_TRENDING = {"cust_prior_orders", "cust_tenure_days", "month"}
_mlflow_lock = asyncio.Lock()


# ------------------------------------------------------------------ MLflow setup
def _mlflow():
    os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")
    os.environ.setdefault("DO_NOT_TRACK", "true")
    import mlflow

    s = get_settings()
    uri = s.mlflow_tracking_uri
    if uri.startswith("sqlite:///"):
        Path(uri.removeprefix("sqlite:///")).parent.mkdir(parents=True, exist_ok=True)
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(os.environ.get("MLFLOW_REGISTRY_URI", uri))
    return mlflow


def _experiment(mlflow, task: str) -> str:
    s = get_settings()
    name = f"{s.mlflow_experiment_prefix}-{task}"
    exp = mlflow.get_experiment_by_name(name)
    if exp is not None:
        return exp.experiment_id
    artifact_location = None
    if s.mlflow_tracking_uri.startswith(("sqlite:", "file:")) or "://" not in s.mlflow_tracking_uri:
        root = Path(s.mlflow_artifact_root) / name
        root.mkdir(parents=True, exist_ok=True)
        artifact_location = root.resolve().as_uri()
    return mlflow.create_experiment(name, artifact_location=artifact_location)


def model_name(task: str) -> str:
    return f"{get_settings().mlflow_experiment_prefix}-{task}"


# ------------------------------------------------------------------ preprocessing
def _preprocessor(scale: bool):
    from sklearn.compose import ColumnTransformer
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    num_steps = [("impute", SimpleImputer(strategy="median"))] + ([("scale", StandardScaler())] if scale else [])
    return ColumnTransformer([
        ("num", Pipeline(num_steps), FEATURES),
        ("cat", OneHotEncoder(handle_unknown="ignore", min_frequency=20, sparse_output=False), ORDER_CATEGORICAL),
    ])


def _time_split(df: pd.DataFrame, test_frac: float = 0.2) -> tuple[pd.DataFrame, pd.DataFrame]:
    df = df.sort_values(["order_date", "id"]).reset_index(drop=True)
    if len(df) > MAX_TRAIN_ROWS / (1 - test_frac):
        df = df.iloc[-int(MAX_TRAIN_ROWS / (1 - test_frac)):].reset_index(drop=True)
    cut = int(len(df) * (1 - test_frac))
    return df.iloc[:cut], df.iloc[cut:]


# ------------------------------------------------------------------ classification
def _numpy_logreg():
    """The platform's original algorithm (engine.ml.fit_logistic) as an sklearn-style estimator."""
    from sklearn.base import BaseEstimator, ClassifierMixin

    class NumpyLogReg(ClassifierMixin, BaseEstimator):
        def fit(self, X, y):
            self.w_ = ml.fit_logistic(np.asarray(X, dtype=float), np.asarray(y, dtype=float))
            self.classes_ = np.array([0, 1])
            return self

        def predict_proba(self, X):
            X = np.asarray(X, dtype=float)
            p = 1 / (1 + np.exp(-np.clip(np.hstack([np.ones((len(X), 1)), X]) @ self.w_, -30, 30)))
            return np.column_stack([1 - p, p])

        def predict(self, X):
            return (self.predict_proba(X)[:, 1] >= 0.5).astype(int)

    return NumpyLogReg()


def classification_candidates(pos_weight: float) -> dict[str, Callable[[], Any]]:
    from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from xgboost import XGBClassifier

    return {
        "baseline_numpy_logreg": lambda: Pipeline([("prep", _preprocessor(True)), ("model", _numpy_logreg())]),
        "logistic_regression": lambda: Pipeline([("prep", _preprocessor(True)), ("model", LogisticRegression(
            max_iter=2000, class_weight="balanced", C=0.5))]),
        "random_forest": lambda: Pipeline([("prep", _preprocessor(False)), ("model", RandomForestClassifier(
            n_estimators=160, min_samples_leaf=20, max_features="sqrt", class_weight="balanced_subsample",
            n_jobs=-1, random_state=7))]),
        "hist_gradient_boosting": lambda: Pipeline([("prep", _preprocessor(False)), ("model", HistGradientBoostingClassifier(
            max_iter=250, learning_rate=0.05, max_leaf_nodes=31, l2_regularization=1.0, class_weight="balanced",
            early_stopping=True, random_state=7))]),
        "xgboost": lambda: Pipeline([("prep", _preprocessor(False)), ("model", XGBClassifier(
            n_estimators=350, learning_rate=0.05, max_depth=4, subsample=0.85, colsample_bytree=0.8,
            min_child_weight=5, reg_lambda=2.0, scale_pos_weight=pos_weight, eval_metric="aucpr",
            tree_method="hist", n_jobs=2, random_state=7))]),
    }


def _classification_metrics(y: np.ndarray, p: np.ndarray, threshold: float) -> dict:
    from sklearn.metrics import (average_precision_score, brier_score_loss, f1_score, log_loss,
                                 precision_score, recall_score, roc_auc_score)

    yhat = (p >= threshold).astype(int)
    return {"roc_auc": float(roc_auc_score(y, p)), "pr_auc": float(average_precision_score(y, p)),
            "log_loss": float(log_loss(y, np.clip(p, 1e-6, 1 - 1e-6))), "brier": float(brier_score_loss(y, p)),
            "f1": float(f1_score(y, yhat, zero_division=0)), "precision": float(precision_score(y, yhat, zero_division=0)),
            "recall": float(recall_score(y, yhat, zero_division=0)), "threshold": float(threshold),
            "positive_rate": float(y.mean())}


def _best_threshold(y: np.ndarray, p: np.ndarray) -> float:
    from sklearn.metrics import precision_recall_curve

    prec, rec, thr = precision_recall_curve(y, p)
    f1 = 2 * prec * rec / np.clip(prec + rec, 1e-12, None)
    return float(thr[int(np.nanargmax(f1[:-1]))]) if len(thr) else 0.5


def _fit_classifiers(train: pd.DataFrame, test: pd.DataFrame) -> list[dict]:
    from sklearn.model_selection import TimeSeriesSplit
    from sklearn.metrics import roc_auc_score

    X, y = train[FEATURES + ORDER_CATEGORICAL], train["is_cancelled"].to_numpy()
    Xt, yt = test[FEATURES + ORDER_CATEGORICAL], test["is_cancelled"].to_numpy()
    if y.sum() < 10 or yt.sum() < 3:
        raise ValueError("too few cancellations to train a classifier")
    pos_weight = float((len(y) - y.sum()) / max(1, y.sum()))
    out = []
    for name, make in classification_candidates(pos_weight).items():
        t0 = time.perf_counter()
        cv = []
        for tr, va in TimeSeriesSplit(n_splits=3).split(X):
            if y[va].sum() == 0 or y[tr].sum() == 0:
                continue
            m = make().fit(X.iloc[tr], y[tr])
            cv.append(float(roc_auc_score(y[va], m.predict_proba(X.iloc[va])[:, 1])))
        # threshold chosen on the last 15% of TRAIN (never on test)
        cut = int(len(X) * 0.85)
        m_thr = make().fit(X.iloc[:cut], y[:cut])
        thr = _best_threshold(y[cut:], m_thr.predict_proba(X.iloc[cut:])[:, 1])
        model = make().fit(X, y)
        p = model.predict_proba(Xt)[:, 1]
        metrics = _classification_metrics(yt, p, thr)
        metrics.update(cv_roc_auc_mean=float(np.mean(cv)) if cv else None, cv_roc_auc_std=float(np.std(cv)) if cv else None,
                       fit_seconds=round(time.perf_counter() - t0, 2))
        out.append({"name": name, "model": model, "metrics": metrics, "test_scores": p})
    return out


# ------------------------------------------------------------------ regression
def _numpy_ols():
    from sklearn.base import BaseEstimator, RegressorMixin

    class NumpyOLS(RegressorMixin, BaseEstimator):
        def fit(self, X, y):
            self.w_, _ = ml.fit_linear(np.asarray(X, dtype=float), np.asarray(y, dtype=float))
            return self

        def predict(self, X):
            X = np.asarray(X, dtype=float)
            return np.hstack([np.ones((len(X), 1)), X]) @ self.w_

    return NumpyOLS()


def regression_candidates() -> dict[str, Callable[[], Any]]:
    from sklearn.compose import TransformedTargetRegressor
    from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import Pipeline
    from xgboost import XGBRegressor

    def log_target(est):  # order values are right-skewed: fit on log1p, predict on the original scale
        return TransformedTargetRegressor(regressor=est, func=np.log1p, inverse_func=np.expm1)

    return {
        "baseline_numpy_ols": lambda: Pipeline([("prep", _preprocessor(True)), ("model", _numpy_ols())]),
        "ridge": lambda: Pipeline([("prep", _preprocessor(True)), ("model", log_target(Ridge(alpha=1.0)))]),
        "random_forest": lambda: Pipeline([("prep", _preprocessor(False)), ("model", log_target(RandomForestRegressor(
            n_estimators=160, min_samples_leaf=10, max_features=0.6, n_jobs=-1, random_state=7)))]),
        "hist_gradient_boosting": lambda: Pipeline([("prep", _preprocessor(False)), ("model", log_target(
            HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05, l2_regularization=1.0, random_state=7)))]),
        "xgboost": lambda: Pipeline([("prep", _preprocessor(False)), ("model", log_target(XGBRegressor(
            n_estimators=400, learning_rate=0.05, max_depth=5, subsample=0.85, colsample_bytree=0.8,
            reg_lambda=2.0, tree_method="hist", n_jobs=2, random_state=7)))]),
    }


def _regression_metrics(y: np.ndarray, p: np.ndarray) -> dict:
    from sklearn.metrics import mean_absolute_error, r2_score

    return {"rmse": float(np.sqrt(np.mean((y - p) ** 2))), "mae": float(mean_absolute_error(y, p)),
            "r2": float(r2_score(y, p)), "mape_pct": float(np.mean(np.abs(y - p) / np.clip(np.abs(y), 1, None)) * 100)}


def _fit_regressors(train: pd.DataFrame, test: pd.DataFrame) -> list[dict]:
    from sklearn.model_selection import TimeSeriesSplit

    tr_b = train[~train["is_cancelled"].astype(bool)]
    te_b = test[~test["is_cancelled"].astype(bool)]
    X, y = tr_b[FEATURES + ORDER_CATEGORICAL], tr_b["order_value"].to_numpy()
    Xt, yt = te_b[FEATURES + ORDER_CATEGORICAL], te_b["order_value"].to_numpy()
    out = []
    for name, make in regression_candidates().items():
        t0 = time.perf_counter()
        cv = []
        for tr, va in TimeSeriesSplit(n_splits=3).split(X):
            m = make().fit(X.iloc[tr], y[tr])
            cv.append(float(np.sqrt(np.mean((y[va] - m.predict(X.iloc[va])) ** 2))))
        model = make().fit(X, y)
        p = model.predict(Xt)
        metrics = _regression_metrics(yt, p) | {"cv_rmse_mean": float(np.mean(cv)), "cv_rmse_std": float(np.std(cv)),
                                                "fit_seconds": round(time.perf_counter() - t0, 2)}
        out.append({"name": name, "model": model, "metrics": metrics, "test_scores": p})
    return out


# ------------------------------------------------------------------ forecasting
def _fc_holt(series: np.ndarray, h: int) -> np.ndarray:
    return ml.ets_forecast(series, h)[1]


def _fc_seasonal_naive(series: np.ndarray, h: int) -> np.ndarray:
    last = series[-7:]
    return np.array([last[i % 7] for i in range(h)])


def _fc_holt_winters(series: np.ndarray, h: int) -> np.ndarray:
    from statsmodels.tsa.holtwinters import ExponentialSmoothing

    m = ExponentialSmoothing(series, trend="add", damped_trend=True, seasonal="add", seasonal_periods=7,
                             initialization_method="estimated").fit(optimized=True)
    return np.asarray(m.forecast(h))


def _fc_sarimax(series: np.ndarray, h: int) -> np.ndarray:
    import warnings

    from statsmodels.tsa.statespace.sarimax import SARIMAX

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        m = SARIMAX(np.log1p(series), order=(1, 1, 1), seasonal_order=(1, 0, 1, 7),
                    enforce_stationarity=False, enforce_invertibility=False).fit(disp=False, maxiter=200)
    return np.expm1(np.asarray(m.forecast(h)))


def _fc_xgb(series: np.ndarray, h: int) -> np.ndarray:
    """Direct multi-horizon: features use only values ≥ h days old, so no recursion is needed."""
    from xgboost import XGBRegressor

    lags = [h, h + 1, h + 6, h + 13, h + 27]
    n = len(series)
    rows, ys = [], []
    for t in range(max(lags) + 1, n):
        rows.append([series[t - lag] for lag in lags] + [t % 7, np.mean(series[t - h - 6:t - h + 1])])
        ys.append(series[t])
    if len(rows) < 30:
        return _fc_seasonal_naive(series, h)
    model = XGBRegressor(n_estimators=300, learning_rate=0.05, max_depth=3, subsample=0.9, n_jobs=2, random_state=7)
    model.fit(np.array(rows), np.array(ys))
    preds = []
    for k in range(h):
        t = n + k
        preds.append([series[t - lag] for lag in lags] + [t % 7, np.mean(series[t - h - 6:t - h + 1])])
    return model.predict(np.array(preds))


FORECASTERS: dict[str, Callable[[np.ndarray, int], np.ndarray]] = {
    "baseline_holt_ets": _fc_holt, "seasonal_naive": _fc_seasonal_naive, "holt_winters": _fc_holt_winters,
    "sarimax": _fc_sarimax, "xgboost_direct": _fc_xgb,
}


class ForecastModel:
    """MLflow pyfunc payload: re-runs the champion method on its training series."""

    def __init__(self, method: str, series: list[float], last_date: str):
        self.method, self.series, self.last_date = method, series, last_date

    def forecast(self, horizon: int) -> pd.DataFrame:
        values = FORECASTERS[self.method](np.asarray(self.series, dtype=float), int(horizon))
        start = pd.Timestamp(self.last_date) + pd.Timedelta(days=1)
        return pd.DataFrame({"date": pd.date_range(start, periods=int(horizon)).date.astype(str),
                             "revenue": np.round(values, 2)})


def _fit_forecasters(series: np.ndarray, horizon: int = 7, origins: int = 3) -> list[dict]:
    out = []
    for name, fn in FORECASTERS.items():
        t0 = time.perf_counter()
        errs, apes, smapes = [], [], []
        try:
            for k in range(origins, 0, -1):
                cut = len(series) - k * horizon
                train, test = series[:cut], series[cut:cut + horizon]
                pred = fn(train, horizon)
                errs.extend(np.abs(test - pred))
                apes.extend(np.abs(test - pred) / np.clip(np.abs(test), 1, None))
                smapes.extend(2 * np.abs(test - pred) / np.clip(np.abs(test) + np.abs(pred), 1, None))
        except Exception as exc:
            logger.warning("forecaster %s failed: %s", name, exc)
            continue
        metrics = {"mae": float(np.mean(errs)), "mape_pct": float(np.mean(apes) * 100),
                   "smape_pct": float(np.mean(smapes) * 100), "backtest_origins": origins, "horizon_days": horizon,
                   "fit_seconds": round(time.perf_counter() - t0, 2)}
        out.append({"name": name, "model": None, "metrics": metrics, "residual_mae": float(np.mean(errs))})
    return out


# ------------------------------------------------------------------ orchestration
def _pick(cands: list[dict], task: str) -> dict:
    metric, direction = PRIMARY[task]
    valid = [c for c in cands if c["metrics"].get(metric) is not None and not math.isnan(c["metrics"][metric])]
    return (max if direction == "max" else min)(valid, key=lambda c: c["metrics"][metric])


def _better(a: float, b: float, task: str) -> bool:
    return a > b if PRIMARY[task][1] == "max" else a < b


def _clean_metrics(m: dict) -> dict:
    return {k: (round(v, 6) if isinstance(v, float) else v) for k, v in m.items() if v is not None}


def _log_to_mlflow(task: str, cands: list[dict], champion: dict, context: dict, artifacts: dict,
                   champion_model: Any, input_example: pd.DataFrame | None) -> dict:
    mlflow = _mlflow()
    from mlflow import MlflowClient

    exp_id = _experiment(mlflow, task)
    info: dict[str, Any] = {"experiment_id": exp_id, "experiment_name": model_name(task)}
    with mlflow.start_run(experiment_id=exp_id, run_name=f"{task}-comparison-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}") as parent:
        mlflow.set_tags({"dataforge.task": task, "dataforge.kind": "model_comparison", "champion": champion["name"],
                         **{f"data.{k}": str(v) for k, v in context.items()}})
        mlflow.log_params({k: v for k, v in context.items() if isinstance(v, (int, float, str))})
        for c in cands:
            with mlflow.start_run(experiment_id=exp_id, run_name=c["name"], nested=True) as child:
                mlflow.set_tags({"dataforge.task": task, "candidate": c["name"], "is_champion": str(c is champion)})
                if c.get("model") is not None and hasattr(c["model"], "get_params"):
                    params = {k: v for k, v in c["model"].get_params(deep=True).items()
                              if k.startswith("model__") and isinstance(v, (int, float, str, bool)) and len(str(v)) < 200}
                    mlflow.log_params(dict(list(params.items())[:80]))
                mlflow.log_metrics({k: float(v) for k, v in c["metrics"].items()
                                    if isinstance(v, (int, float)) and not isinstance(v, bool)})
                c["mlflow_run_id"] = child.info.run_id
        mlflow.log_metrics({f"champion_{k}": float(v) for k, v in champion["metrics"].items()
                            if isinstance(v, (int, float)) and not isinstance(v, bool)})
        for fname, payload in artifacts.items():
            mlflow.log_dict(payload, fname)
        info["parent_run_id"] = parent.info.run_id

        name = model_name(task)
        if task == "revenue_forecast":
            import mlflow.pyfunc

            class _Wrapper(mlflow.pyfunc.PythonModel):
                def __init__(self, fm: ForecastModel):
                    self.fm = fm

                def predict(self, context, model_input, params=None):
                    h = int(model_input["horizon"].iloc[0]) if "horizon" in model_input else 14
                    return self.fm.forecast(h)

            mi = mlflow.pyfunc.log_model(name="model", python_model=_Wrapper(champion_model),
                                         registered_model_name=name, input_example=pd.DataFrame({"horizon": [14]}))
        else:
            from mlflow.models import infer_signature
            import mlflow.sklearn

            sig = infer_signature(input_example, champion_model.predict(input_example)) if input_example is not None else None
            # cloudpickle: the registry only holds models this platform trained itself, and the
            # baseline estimators are custom classes that the skops allow-list cannot express
            mi = mlflow.sklearn.log_model(champion_model, name="model", registered_model_name=name,
                                          signature=sig, input_example=input_example,
                                          serialization_format="cloudpickle")
        version = str(mi.registered_model_version)
        client = MlflowClient()
        client.set_registered_model_alias(name, "champion", version)
        client.set_model_version_tag(name, version, "candidate", champion["name"])
        info.update(model_name=name, model_version=version, model_uri=f"models:/{name}@champion")
    return info


def _permutation_importance(model, X: pd.DataFrame, y: np.ndarray, task: str, n: int = 3000) -> list[dict]:
    from sklearn.inspection import permutation_importance

    if len(X) > n:
        idx = np.random.default_rng(7).choice(len(X), n, replace=False)
        X, y = X.iloc[idx], y[idx]
    scoring = "roc_auc" if task == "cancellation" else "neg_root_mean_squared_error"
    r = permutation_importance(model, X, y, scoring=scoring, n_repeats=4, random_state=7, n_jobs=1)
    order = np.argsort(-r.importances_mean)
    return [{"feature": X.columns[i], "importance": round(float(r.importances_mean[i]), 5),
             "std": round(float(r.importances_std[i]), 5)} for i in order]


def _run_order_task_sync(task: str, feats: pd.DataFrame, context: dict) -> dict:
    train, test = _time_split(feats)
    cands = _fit_classifiers(train, test) if task == "cancellation" else _fit_regressors(train, test)
    champion = _pick(cands, task)
    baseline = next(c for c in cands if c["name"].startswith("baseline"))
    cols = FEATURES + ORDER_CATEGORICAL
    if task == "cancellation":
        imp = _permutation_importance(champion["model"], test[cols], test["is_cancelled"].to_numpy(), task)
        test_rows = len(test)
    else:
        tb = test[~test["is_cancelled"].astype(bool)]
        imp = _permutation_importance(champion["model"], tb[cols], tb["order_value"].to_numpy(), task)
        test_rows = len(tb)
    context = context | {"train_rows": len(train), "test_rows": test_rows,
                         "train_until": str(train["order_date"].max()), "test_from": str(test["order_date"].min()),
                         "test_until": str(test["order_date"].max())}
    leaderboard = [{"name": c["name"], **_clean_metrics(c["metrics"])} for c in cands]
    artifacts = {"leaderboard.json": leaderboard, "feature_importance.json": imp,
                 "feature_list.json": {"numeric": FEATURES, "categorical": ORDER_CATEGORICAL}}
    tracking = _log_to_mlflow(task, cands, champion, context, artifacts, champion["model"], test[cols].head(5))
    return {"candidates": cands, "champion": champion, "baseline": baseline, "context": context,
            "importance": imp, "tracking": tracking, "train": train}


def _run_forecast_sync(series: np.ndarray, last_date: str, context: dict) -> dict:
    cands = _fit_forecasters(series)
    champion = _pick(cands, "revenue_forecast")
    baseline = next(c for c in cands if c["name"].startswith("baseline"))
    fm = ForecastModel(champion["name"], [float(x) for x in series], last_date)
    fc = fm.forecast(14)
    band = 1.96 * champion["residual_mae"] * 1.25  # ≈σ from MAE for a normal error
    fc["lower"], fc["upper"] = np.round(np.clip(fc["revenue"] - band, 0, None), 2), np.round(fc["revenue"] + band, 2)
    leaderboard = [{"name": c["name"], **_clean_metrics(c["metrics"])} for c in cands]
    tracking = _log_to_mlflow("revenue_forecast", cands, champion, context,
                              {"leaderboard.json": leaderboard, "forecast.json": fc.to_dict("records")}, fm, None)
    return {"candidates": cands, "champion": champion, "baseline": baseline, "context": context,
            "forecast": fc.to_dict("records"), "tracking": tracking}


async def run_experiment(task: str, promote: bool = True, trigger: str = "manual") -> dict:
    if task not in TASKS:
        raise ValueError(f"task must be one of {TASKS}")
    started = datetime.now(timezone.utc)
    state = await db.pipeline_state.find_one({"_id": "main"}) or {}
    context = {"silver_watermark": state.get("silver_watermark") or "", "trigger": trigger}
    async with _mlflow_lock:  # one MLflow writer per process (sqlite store)
        if task == "revenue_forecast":
            days = await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}, {"_id": 0, "date": 1, "revenue": 1}) \
                .sort("date", 1).to_list(None)
            if len(days) < 42:
                raise ValueError("need ≥42 completed days of gold metrics")
            series = np.array([float(d["revenue"]) for d in days])
            context |= {"days": len(series), "from": days[0]["date"], "to": days[-1]["date"]}
            res = await asyncio.to_thread(_run_forecast_sync, series, days[-1]["date"], context)
        else:
            feats = await get_order_features()
            if len(feats) < 400:
                raise ValueError("need ≥400 silver orders")
            context |= {"rows": len(feats)}
            res = await asyncio.to_thread(_run_order_task_sync, task, feats, context)

    champion, baseline = res["champion"], res["baseline"]
    metric, _ = PRIMARY[task]
    beats = _better(champion["metrics"][metric], baseline["metrics"][metric], task) or champion is baseline
    promoted_id = None
    if promote and beats:
        promoted_id = await _promote(task, res)
    doc = {
        "id": str(uuid.uuid4()), "task": task, "at": started, "trigger": trigger,
        "duration_ms": int((datetime.now(timezone.utc) - started).total_seconds() * 1000),
        "primary_metric": metric, "direction": PRIMARY[task][1],
        "leaderboard": [{"name": c["name"], "metrics": _clean_metrics(c["metrics"]),
                         "mlflow_run_id": c.get("mlflow_run_id")} for c in res["candidates"]],
        "champion": champion["name"], "baseline_metric": baseline["metrics"][metric],
        "champion_metric": champion["metrics"][metric],
        "improvement_vs_baseline": _improvement(champion["metrics"][metric], baseline["metrics"][metric], task),
        "promoted": promoted_id is not None, "promoted_model_id": promoted_id,
        "feature_importance": res.get("importance", [])[:15], "forecast": res.get("forecast"),
        "context": res["context"], "mlflow": res["tracking"],
    }
    await db.ml_experiments.insert_one(dict(doc))
    await db.audit_log.insert_one({"id": str(uuid.uuid4()), "at": datetime.now(timezone.utc), "actor": "mlops",
                                   "action": "model_experiment", "target": task,
                                   "detail": f"{task}: champion {champion['name']} {metric}={champion['metrics'][metric]:.4f} "
                                             f"(baseline {baseline['metrics'][metric]:.4f}); promoted={doc['promoted']}; "
                                             f"MLflow {res['tracking'].get('model_name')} v{res['tracking'].get('model_version')}"})
    return doc


def _improvement(champ: float, base: float, task: str) -> float | None:
    if not base:
        return None
    rel = (champ - base) / abs(base)
    return round(rel if PRIMARY[task][1] == "max" else -rel, 4)


async def _promote(task: str, res: dict) -> str:
    """Champion → platform model registry (ml_models), superseding the active version."""
    platform_task = PLATFORM_TASK[task]
    champ = res["champion"]
    tracking = res["tracking"]
    if task == "revenue_forecast":
        days = res["context"]["days"]
        recent = await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}, {"revenue": 1}).sort("date", -1).limit(56).to_list(56)
        profile = ml._profile({"daily_revenue": np.array([float(d["revenue"]) for d in recent])})  # recent regime (as ml.py)
        predictions = [{"date": r["date"], "revenue": r["revenue"], "lower": r["lower"], "upper": r["upper"]} for r in res["forecast"]]
        metrics = {"backtest_mae": round(champ["metrics"]["mae"], 2), "backtest_mape_pct": round(champ["metrics"]["mape_pct"], 2),
                   "window_days": days}
        features = ["daily_revenue_history"]
        trained_rows = days
    else:
        train = res["train"]
        profile = ml._orders_profile(train.rename(columns={"order_value": "total_amount"}))
        m = champ["metrics"]
        if task == "cancellation":
            metrics = {"auc": round(m["roc_auc"], 4), "pr_auc": round(m["pr_auc"], 4), "precision": round(m["precision"], 4),
                       "recall": round(m["recall"], 4), "f1": round(m["f1"], 4), "threshold": round(m["threshold"], 4),
                       "positive_rate": round(m["positive_rate"], 4)}
            preds = [{"p_cancel": round(float(v), 4)} for v in champ["test_scores"][:60]]
        else:
            metrics = {"r2_test": round(m["r2"], 4), "rmse_test": round(m["rmse"], 2), "mae_test": round(m["mae"], 2),
                       "mape_pct": round(m["mape_pct"], 2)}
            preds = [{"predicted": round(float(v), 2)} for v in champ["test_scores"][:60]]
        predictions = preds
        features = FEATURES + ORDER_CATEGORICAL
        trained_rows = len(train)
    name = {"cancellation": "Cancellation Risk Classifier", "order_value": "Order Value Regressor",
            "revenue_forecast": "Daily Revenue Forecast"}[task]
    doc = ml._model_doc(name=name, task=platform_task, algorithm=f"{champ['name']} (MLflow champion)", metrics=metrics,
                        features=features, predictions=predictions, trained_rows=trained_rows, profile=profile,
                        extra={"mlflow": tracking, "feature_importance": res.get("importance", [])[:10],
                               "train_until": res["context"].get("train_until") or res["context"].get("to")})
    prev = await db.ml_models.find_one({"task": platform_task, "status": {"$ne": "superseded"}}, sort=[("trained_at", -1)])
    if prev:
        doc["version"] = int(prev.get("version", 1)) + 1
        doc["previous_metrics"] = prev.get("metrics")
        await db.ml_models.update_many({"task": platform_task, "status": {"$ne": "superseded"}}, {"$set": {"status": "superseded"}})
    await db.ml_models.insert_one(dict(doc))
    return doc["id"]


# ------------------------------------------------------------------ monitoring
def _ks_psi(train: pd.DataFrame, live: pd.DataFrame, cols: list[str]) -> list[dict]:
    from scipy.stats import ks_2samp

    out = []
    for c in cols:
        a = pd.to_numeric(train[c], errors="coerce").dropna().to_numpy()
        b = pd.to_numeric(live[c], errors="coerce").dropna().to_numpy()
        if len(a) < 20 or len(b) < 20:
            continue
        ks = ks_2samp(a, b)
        out.append({"feature": c, "ks_stat": round(float(ks.statistic), 4), "ks_p": round(float(ks.pvalue), 6),
                    "psi": ml.psi(a, b), "train_mean": round(float(a.mean()), 4), "live_mean": round(float(b.mean()), 4)})
    return out


def _monitor_sync(task: str, model_uri: str, feats: pd.DataFrame, train_until: str, metrics_ref: dict) -> dict:
    _mlflow()
    import mlflow.sklearn

    model = mlflow.sklearn.load_model(model_uri)
    cutoff = pd.Timestamp(train_until)
    if cutoff.tzinfo is None:
        cutoff = cutoff.tz_localize("UTC")
    train = feats[feats["order_date"] <= cutoff]
    live = feats[feats["order_date"] > cutoff]
    settled = live[live["order_date"] < pd.Timestamp(datetime.now(timezone.utc)) - pd.Timedelta(days=1)]  # labels settled
    cols = FEATURES + ORDER_CATEGORICAL
    drift = _ks_psi(train.tail(20000), live, FEATURES)
    out: dict[str, Any] = {"live_rows": int(len(live)), "labelled_rows": int(len(settled)), "data_drift": drift}
    if task == "cancellation" and len(settled) >= 50 and settled["is_cancelled"].nunique() == 2:
        p = model.predict_proba(settled[cols])[:, 1]
        live_m = _classification_metrics(settled["is_cancelled"].to_numpy(), p, metrics_ref.get("threshold", 0.5))
        out["live_metrics"] = _clean_metrics(live_m)
        out["degradation"] = round((metrics_ref["auc"] - live_m["roc_auc"]) / max(1e-9, metrics_ref["auc"]), 4)
    elif task == "order_value":
        sb = settled[~settled["is_cancelled"].astype(bool)]
        if len(sb) >= 50:
            p = model.predict(sb[cols])
            live_m = _regression_metrics(sb["order_value"].to_numpy(), p)
            out["live_metrics"] = _clean_metrics(live_m)
            out["degradation"] = round((live_m["rmse"] - metrics_ref["rmse_test"]) / max(1e-9, metrics_ref["rmse_test"]), 4)
    return out


async def monitor(task: str) -> dict:
    """Model drift (live vs. test performance) + data drift (KS, PSI) for the promoted champion."""
    if task not in ("cancellation", "order_value"):
        raise ValueError("performance monitoring applies to cancellation and order_value")
    model_doc = await db.ml_models.find_one({"task": PLATFORM_TASK[task], "status": {"$ne": "superseded"},
                                             "extra.mlflow.model_uri": {"$exists": True}}, sort=[("trained_at", -1)])
    if not model_doc:
        raise ValueError("no MLflow-registered champion for this task yet — run an experiment first")
    tracking = model_doc["extra"]["mlflow"]
    feats = await get_order_features()
    uri = f"models:/{tracking['model_name']}/{tracking['model_version']}"
    res = await asyncio.to_thread(_monitor_sync, task, uri, feats, model_doc["extra"]["train_until"], model_doc["metrics"])
    for d in res["data_drift"]:
        d["time_trending"] = d["feature"] in TIME_TRENDING
    worst_psi = max((d["psi"] for d in res["data_drift"] if d["psi"] is not None and not d["time_trending"]), default=0.0)
    degr = res.get("degradation")
    status = "healthy"
    if (degr is not None and degr > 0.10) or worst_psi > ml.DRIFT_ALERT:
        status = "degraded"
    elif (degr is not None and degr > 0.05) or worst_psi > ml.DRIFT_WATCH:
        status = "watch"
    doc = {"id": str(uuid.uuid4()), "at": datetime.now(timezone.utc), "task": task, "model_id": model_doc["id"],
           "model_version": model_doc.get("version"), "mlflow_model": f"{tracking['model_name']} v{tracking['model_version']}",
           "status": status, "worst_psi": round(float(worst_psi), 4), **res}
    await db.ml_performance.insert_one(dict(doc))
    try:  # monitoring metrics as an MLflow run, next to the training runs
        mlflow = _mlflow()
        exp_id = _experiment(mlflow, task)
        with mlflow.start_run(experiment_id=exp_id, run_name=f"monitor-{datetime.now(timezone.utc):%Y%m%dT%H%M}"):
            mlflow.set_tags({"dataforge.kind": "monitoring", "status": status, "model_version": tracking["model_version"]})
            mlflow.log_metric("worst_psi", float(worst_psi))
            if degr is not None:
                mlflow.log_metric("degradation", float(degr))
            for k, v in (res.get("live_metrics") or {}).items():
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    mlflow.log_metric(f"live_{k}", float(v))
    except Exception:
        logger.exception("mlflow monitoring log failed")
    await db.ml_models.update_one({"id": model_doc["id"]}, {"$set": {"monitoring_latest": {
        k: doc[k] for k in ("at", "status", "worst_psi")} | {"degradation": degr}}})
    return doc


# ------------------------------------------------------------------ registry views
async def list_experiments(task: str | None = None, limit: int = 20) -> list[dict]:
    q = {"task": task} if task else {}
    return await db.ml_experiments.find(q, {"_id": 0}).sort("at", -1).limit(limit).to_list(limit)


async def list_performance(limit: int = 20) -> list[dict]:
    return await db.ml_performance.find({}, {"_id": 0}).sort("at", -1).limit(limit).to_list(limit)


def _registry_sync() -> list[dict]:
    _mlflow()
    from mlflow import MlflowClient

    client = MlflowClient()
    out = []
    for task in TASKS:
        name = model_name(task)
        try:
            versions = client.search_model_versions(f"name='{name}'")
        except Exception:
            continue
        champion = None
        try:
            champion = client.get_model_version_by_alias(name, "champion").version
        except Exception:
            pass
        out.append({"task": task, "model_name": name, "champion_version": champion,
                    "versions": [{"version": v.version, "run_id": v.run_id, "status": v.status,
                                  "candidate": (v.tags or {}).get("candidate"),
                                  "created_at": datetime.fromtimestamp(v.creation_timestamp / 1000, timezone.utc).isoformat()}
                                 for v in sorted(versions, key=lambda v: -int(v.version))][:10]})
    return out


async def registry() -> dict:
    s = get_settings()
    models = await asyncio.to_thread(_registry_sync)
    return {"tracking_uri": s.mlflow_tracking_uri.split("@")[-1], "models": models,
            "ui_url": os.environ.get("MLFLOW_UI_URL")}


def json_safe(doc: Any) -> Any:
    return json.loads(json.dumps(doc, default=str))
