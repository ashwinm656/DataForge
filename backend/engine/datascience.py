"""Data Science Studio: exploratory analysis, statistical inference and A/B testing.

Everything runs on real Silver/Gold data (via engine.features loaders) with SciPy and
statsmodels. Each test reports statistic, p-value, effect size and n, and the battery
is corrected for multiple comparisons (Benjamini–Hochberg FDR).
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import uuid
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd
from scipy import stats

from lib.db import db
from lib.dates import today_iso
from engine.features import orders_frame

ALPHA = 0.05


def _f(v: Any, nd: int = 6) -> float | None:
    if v is None:
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(x) or math.isinf(x) else round(x, nd)


# ------------------------------------------------------------------ EDA
def eda_frame(df: pd.DataFrame, numeric: list[str], categorical: list[str]) -> dict:
    profile = []
    for c in numeric:
        s = pd.to_numeric(df[c], errors="coerce")
        clean = s.dropna()
        q1, q3 = (clean.quantile(0.25), clean.quantile(0.75)) if len(clean) else (np.nan, np.nan)
        iqr = q3 - q1
        outliers = int(((clean < q1 - 1.5 * iqr) | (clean > q3 + 1.5 * iqr)).sum()) if len(clean) else 0
        profile.append({
            "column": c, "kind": "numeric", "n": int(len(clean)), "null_pct": _f(s.isna().mean() * 100, 2),
            "mean": _f(clean.mean()), "std": _f(clean.std()), "min": _f(clean.min()), "p25": _f(q1),
            "median": _f(clean.median()), "p75": _f(q3), "max": _f(clean.max()),
            "skew": _f(stats.skew(clean)) if len(clean) > 2 else None,
            "kurtosis": _f(stats.kurtosis(clean)) if len(clean) > 3 else None,
            "iqr_outliers": outliers,
        })
    for c in categorical:
        s = df[c].astype("string")
        vc = s.value_counts(dropna=True)
        profile.append({"column": c, "kind": "categorical", "n": int(s.notna().sum()),
                        "null_pct": _f(s.isna().mean() * 100, 2), "distinct": int(vc.size),
                        "top": [{"value": str(k), "count": int(v), "share": _f(v / max(1, vc.sum()), 4)} for k, v in vc.head(8).items()]})
    num = df[numeric].apply(pd.to_numeric, errors="coerce")
    corr = num.corr(method="spearman").round(3)
    return {"rows": int(len(df)), "profile": profile,
            "correlation": {"method": "spearman", "columns": numeric,
                            "matrix": [[_f(v, 3) for v in row] for row in corr.to_numpy()]}}


def histogram(values: pd.Series, bins: int = 30, log: bool = False) -> list[dict]:
    v = pd.to_numeric(values, errors="coerce").dropna()
    v = v[v > 0] if log else v
    if v.empty:
        return []
    data = np.log10(v) if log else v
    counts, edges = np.histogram(data, bins=bins)
    return [{"start": _f(10 ** edges[i] if log else edges[i], 2), "end": _f(10 ** edges[i + 1] if log else edges[i + 1], 2),
             "count": int(counts[i])} for i in range(len(counts))]


async def eda() -> dict:
    orders = await orders_frame()
    if orders.empty:
        raise ValueError("no silver orders yet — run a pipeline first")
    numeric = ["total_amount", "units", "item_count", "discount_rate", "basket_categories", "avg_unit_price"]
    categorical = ["status", "channel", "region", "segment"]
    out = await asyncio.to_thread(eda_frame, orders, numeric, categorical)
    out["histograms"] = {"order_value_log": histogram(orders["total_amount"], 30, log=True)}
    daily = pd.DataFrame(await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}, {"_id": 0}).sort("date", 1).to_list(None))
    if not daily.empty:
        dnum = [c for c in ("revenue", "orders_total", "aov", "cancellation_rate", "on_time_rate", "active_customers") if c in daily]
        out["daily"] = await asyncio.to_thread(eda_frame, daily, dnum, [])
        out["daily"]["span"] = {"from": daily["date"].iloc[0], "to": daily["date"].iloc[-1], "days": int(len(daily))}
    out["generated_at"] = datetime.now(timezone.utc)
    return out


# ------------------------------------------------------------------ hypothesis tests
def _result(test_id: str, question: str, method: str, statistic: float, p: float, n: int,
            effect: dict | None = None, detail: dict | None = None) -> dict:
    return {"id": test_id, "question": question, "method": method, "statistic": _f(statistic, 4),
            "p_value": _f(p, 8), "n": int(n), "effect_size": effect or {}, "detail": detail or {}}


def run_test_battery(orders: pd.DataFrame, daily: pd.DataFrame) -> list[dict]:
    import statsmodels.formula.api as smf
    from statsmodels.tsa.seasonal import STL
    from statsmodels.tsa.stattools import adfuller

    results: list[dict] = []
    o = orders.copy()
    o["cancelled"] = (o["status"] == "cancelled").astype(int)

    # 1. cancellation × channel — χ² test of independence + Cramér's V
    ct = pd.crosstab(o["channel"], o["cancelled"])
    if ct.shape[0] > 1 and ct.shape[1] == 2:
        chi2, p, dof, _ = stats.chi2_contingency(ct)
        v = math.sqrt(chi2 / (ct.to_numpy().sum() * (min(ct.shape) - 1)))
        rates = (ct[1] / ct.sum(axis=1)).round(4).to_dict()
        results.append(_result("chi2_cancel_channel", "Does the cancellation rate depend on the sales channel?",
                               f"Pearson χ² test of independence (dof={dof})", chi2, p, int(ct.to_numpy().sum()),
                               {"cramers_v": _f(v, 4)}, {"cancel_rate_by_channel": rates}))

    # 2. order value by region — Kruskal-Wallis (robust) with one-way ANOVA alongside
    billable = o[~o["status"].isin(["cancelled", "unknown"])]
    groups = [g["total_amount"].to_numpy() for _, g in billable.groupby("region") if len(g) >= 5]
    if len(groups) >= 2:
        h, p = stats.kruskal(*groups)
        f_stat, p_anova = stats.f_oneway(*groups)
        n = sum(len(g) for g in groups)
        eps2 = (h - len(groups) + 1) / (n - len(groups))
        results.append(_result("kruskal_value_region", "Does order value differ across regions?",
                               "Kruskal–Wallis H (one-way ANOVA F shown for reference)", h, p, n,
                               {"epsilon_squared": _f(max(0.0, eps2), 4)},
                               {"anova_f": _f(f_stat, 4), "anova_p": _f(p_anova, 8),
                                "median_by_region": billable.groupby("region")["total_amount"].median().round(2).to_dict()}))

    # 3. weekend vs weekday daily revenue — Welch t + Mann-Whitney, Cohen's d
    if not daily.empty and len(daily) >= 14:
        d = daily.copy()
        d["dow"] = pd.to_datetime(d["date"]).dt.weekday
        wk, we = d.loc[d["dow"] < 5, "revenue"].astype(float), d.loc[d["dow"] >= 5, "revenue"].astype(float)
        if len(wk) > 2 and len(we) > 2:
            t, p = stats.ttest_ind(we, wk, equal_var=False)
            u, p_u = stats.mannwhitneyu(we, wk, alternative="two-sided")
            pooled = math.sqrt(((len(we) - 1) * we.var() + (len(wk) - 1) * wk.var()) / (len(we) + len(wk) - 2))
            results.append(_result("welch_weekend_revenue", "Is daily revenue different on weekends?",
                                   "Welch two-sample t-test (Mann–Whitney U alongside)", t, p, len(d),
                                   {"cohens_d": _f((we.mean() - wk.mean()) / pooled if pooled else 0, 4)},
                                   {"weekend_mean": _f(we.mean(), 2), "weekday_mean": _f(wk.mean(), 2),
                                    "mann_whitney_u": _f(u, 2), "mann_whitney_p": _f(p_u, 8)}))

    # 4. discount → cancellation — logistic regression with channel/segment controls
    if o["cancelled"].nunique() == 2 and o["discount_rate"].std() > 0:
        try:
            m = smf.logit("cancelled ~ discount_rate + units + C(channel) + C(segment)", data=o).fit(disp=0, maxiter=200)
            coef, p = float(m.params["discount_rate"]), float(m.pvalues["discount_rate"])
            lo, hi = m.conf_int().loc["discount_rate"]
            results.append(_result("logit_discount_cancel",
                                   "Do higher discounts change the odds of cancellation (controlling for channel, segment, units)?",
                                   "Logistic regression (statsmodels Logit, MLE)", coef / max(1e-12, float(m.bse["discount_rate"])), p,
                                   int(m.nobs), {"odds_ratio_per_10pp": _f(math.exp(coef * 0.10), 4)},
                                   {"coef": _f(coef, 4), "ci95": [_f(lo, 4), _f(hi, 4)], "pseudo_r2": _f(m.prsquared, 4),
                                    "llr_p": _f(m.llr_pvalue, 8)}))
        except Exception as exc:  # perfect separation etc.
            results.append(_result("logit_discount_cancel", "Do higher discounts change the odds of cancellation?",
                                   f"Logistic regression failed: {str(exc)[:80]}", float("nan"), float("nan"), len(o)))

    # 5. order value drivers — OLS on log value with HC3 robust errors
    if len(billable) > 50:
        b = billable.assign(log_value=np.log1p(billable["total_amount"].astype(float)))
        m = smf.ols("log_value ~ units + item_count + discount_rate + C(region) + C(channel)", data=b).fit(cov_type="HC3")
        top = (m.params.drop("Intercept").abs().sort_values(ascending=False).head(6).index)
        results.append(_result("ols_value_drivers", "Which factors explain order value?",
                               "OLS on log(1+value), HC3 heteroskedasticity-robust SEs", float(m.fvalue), float(m.f_pvalue),
                               int(m.nobs), {"r_squared": _f(m.rsquared, 4), "adj_r_squared": _f(m.rsquared_adj, 4)},
                               {"coefficients": [{"term": t, "coef": _f(m.params[t], 4), "p": _f(m.pvalues[t], 8)} for t in top]}))

    # 6. fulfilment vs cancellations at day level — Spearman
    if not daily.empty and {"on_time_rate", "cancellation_rate"} <= set(daily.columns):
        dd = daily[["on_time_rate", "cancellation_rate"]].dropna()
        if len(dd) > 10:
            rho, p = stats.spearmanr(dd["on_time_rate"], dd["cancellation_rate"])
            results.append(_result("spearman_ontime_cancel", "Do days with worse on-time delivery have more cancellations?",
                                   "Spearman rank correlation", rho, p, len(dd), {"rho": _f(rho, 4)}))

    # 7. revenue stationarity + seasonal strength — ADF and STL
    if not daily.empty and len(daily) >= 28:
        rev = daily.sort_values("date")["revenue"].astype(float).to_numpy()
        adf_stat, p, lags, nobs, crit, _ = adfuller(rev, autolag="AIC")
        stl = STL(rev, period=7, robust=True).fit()
        var_r = np.var(stl.resid)
        f_season = max(0.0, 1 - var_r / max(1e-12, np.var(stl.seasonal + stl.resid)))
        f_trend = max(0.0, 1 - var_r / max(1e-12, np.var(stl.trend + stl.resid)))
        results.append(_result("adf_revenue", "Is daily revenue stationary (no unit root)?",
                               "Augmented Dickey–Fuller (AIC lag selection) + STL(period=7)", adf_stat, p, int(nobs),
                               {"seasonal_strength": _f(f_season, 4), "trend_strength": _f(f_trend, 4)},
                               {"lags_used": int(lags), "critical_values": {k: _f(v, 4) for k, v in crit.items()}}))

    # multiple-comparison correction across the battery
    from statsmodels.stats.multitest import multipletests

    valid = [r for r in results if r["p_value"] is not None]
    if valid:
        _, p_adj, _, _ = multipletests([r["p_value"] for r in valid], alpha=ALPHA, method="fdr_bh")
        for r, pa in zip(valid, p_adj):
            r["p_adjusted"] = _f(pa, 8)
            r["significant"] = bool(pa < ALPHA)
            r["conclusion"] = ("Reject H0 at FDR 5%" if pa < ALPHA else "Fail to reject H0 at FDR 5%")
    return results


async def hypothesis_tests() -> dict:
    orders = await orders_frame()
    if orders.empty:
        raise ValueError("no silver orders yet — run a pipeline first")
    daily = pd.DataFrame(await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}, {"_id": 0}).sort("date", 1).to_list(None))
    tests = await asyncio.to_thread(run_test_battery, orders, daily)
    doc = {"id": str(uuid.uuid4()), "at": datetime.now(timezone.utc), "alpha": ALPHA, "correction": "benjamini_hochberg",
           "n_orders": int(len(orders)), "n_days": int(len(daily)), "tests": tests}
    await db.ds_test_runs.insert_one(dict(doc))
    return doc


# ------------------------------------------------------------------ A/B testing
SPLITS = ("hash", "channel", "region", "segment")
METRICS = ("conversion", "order_value", "units")


def hash_variant(customer_id: str, experiment: str, treatment_share: float = 0.5) -> str:
    """Deterministic, salted assignment (stable per customer per experiment)."""
    h = int(hashlib.sha256(f"{experiment}:{customer_id}".encode()).hexdigest()[:12], 16) / float(16 ** 12)
    return "B" if h < treatment_share else "A"


def analyze_ab(df: pd.DataFrame, metric: str, alpha: float = ALPHA, expected_share_b: float | None = None,
               mde: float | None = None, seed: int = 7) -> dict:
    """`df` has columns `variant` ∈ {A, B} and the metric inputs (one row per order)."""
    from statsmodels.stats.power import NormalIndPower, TTestIndPower
    from statsmodels.stats.proportion import confint_proportions_2indep, proportion_confint, proportions_ztest

    a, b = df[df["variant"] == "A"], df[df["variant"] == "B"]
    n_a, n_b = len(a), len(b)
    if n_a < 10 or n_b < 10:
        raise ValueError(f"not enough data per variant (A={n_a}, B={n_b}); need ≥10 each")
    out: dict[str, Any] = {"metric": metric, "alpha": alpha, "n": {"A": n_a, "B": n_b}}

    if expected_share_b is not None:  # sample-ratio mismatch guard (only meaningful for randomised splits)
        exp = np.array([(1 - expected_share_b), expected_share_b]) * (n_a + n_b)
        chi2, p_srm = stats.chisquare([n_a, n_b], exp)
        out["srm"] = {"chi2": _f(chi2, 4), "p_value": _f(p_srm, 8), "mismatch": bool(p_srm < 0.001)}

    if "value" in df.columns:  # pre-aggregated per randomisation unit (customer): Welch on unit means
        xa, xb = a["value"].dropna().astype(float).to_numpy(), b["value"].dropna().astype(float).to_numpy()
        t, p = stats.ttest_ind(xb, xa, equal_var=False)
        rng = np.random.default_rng(seed)
        boots = np.array([rng.choice(xb, len(xb)).mean() - rng.choice(xa, len(xa)).mean() for _ in range(2000)])
        pooled = math.sqrt(((len(xa) - 1) * xa.var(ddof=1) + (len(xb) - 1) * xb.var(ddof=1)) / (len(xa) + len(xb) - 2))
        d = (xb.mean() - xa.mean()) / pooled if pooled else 0.0
        power = TTestIndPower().power(effect_size=abs(d), nobs1=len(xb), ratio=len(xa) / len(xb), alpha=alpha) if d else alpha
        out.update(test="Welch t-test on per-customer means (unit of analysis = unit of randomisation), bootstrap CI",
                   statistic=_f(t, 4), p_value=_f(p, 8), estimate={"A": _f(xa.mean(), 5), "B": _f(xb.mean(), 5)},
                   difference=_f(xb.mean() - xa.mean(), 5),
                   difference_ci=[_f(np.percentile(boots, 100 * alpha / 2), 5), _f(np.percentile(boots, 100 * (1 - alpha / 2)), 5)],
                   relative_lift=_f((xb.mean() - xa.mean()) / xa.mean() if xa.mean() else None, 5),
                   effect_size={"cohens_d": _f(d, 4)}, achieved_power=_f(power, 4))
        if mde and pooled:
            out["required_n_per_variant"] = int(math.ceil(TTestIndPower().solve_power(effect_size=mde / pooled, alpha=alpha, power=0.8)))
    elif metric == "conversion":
        conv_a = int((a["status"] != "cancelled").sum())
        conv_b = int((b["status"] != "cancelled").sum())
        pa, pb = conv_a / n_a, conv_b / n_b
        z, p = proportions_ztest([conv_b, conv_a], [n_b, n_a])
        lo, hi = confint_proportions_2indep(conv_b, n_b, conv_a, n_a, method="newcomb")
        h = 2 * math.asin(math.sqrt(pb)) - 2 * math.asin(math.sqrt(pa))
        power = NormalIndPower().power(effect_size=abs(h), nobs1=n_b, ratio=n_a / n_b, alpha=alpha) if h else alpha
        out.update(test="two-proportion z-test (Newcombe CI for the difference)", statistic=_f(z, 4), p_value=_f(p, 8),
                   estimate={"A": _f(pa, 5), "B": _f(pb, 5)},
                   ci_by_variant={k: [_f(x, 5) for x in proportion_confint(c, n, alpha=alpha, method="wilson")]
                                  for k, c, n in (("A", conv_a, n_a), ("B", conv_b, n_b))},
                   difference=_f(pb - pa, 5), difference_ci=[_f(lo, 5), _f(hi, 5)],
                   relative_lift=_f((pb - pa) / pa if pa else None, 5), effect_size={"cohens_h": _f(h, 4)},
                   achieved_power=_f(power, 4))
        if mde:
            h_mde = 2 * math.asin(math.sqrt(min(1, pa + mde))) - 2 * math.asin(math.sqrt(pa))
            out["required_n_per_variant"] = int(math.ceil(NormalIndPower().solve_power(effect_size=abs(h_mde), alpha=alpha, power=0.8)))
    else:
        col = "total_amount" if metric == "order_value" else "units"
        xa = a.loc[~a["status"].isin(["cancelled", "unknown"]), col].astype(float).to_numpy()
        xb = b.loc[~b["status"].isin(["cancelled", "unknown"]), col].astype(float).to_numpy()
        if len(xa) < 10 or len(xb) < 10:
            raise ValueError("not enough completed orders per variant")
        t, p = stats.ttest_ind(xb, xa, equal_var=False)
        u, p_u = stats.mannwhitneyu(xb, xa, alternative="two-sided")
        rng = np.random.default_rng(seed)
        boots = np.array([rng.choice(xb, len(xb)).mean() - rng.choice(xa, len(xa)).mean() for _ in range(2000)])
        pooled = math.sqrt(((len(xa) - 1) * xa.var(ddof=1) + (len(xb) - 1) * xb.var(ddof=1)) / (len(xa) + len(xb) - 2))
        d = (xb.mean() - xa.mean()) / pooled if pooled else 0.0
        power = TTestIndPower().power(effect_size=abs(d), nobs1=len(xb), ratio=len(xa) / len(xb), alpha=alpha) if d else alpha
        out.update(test="Welch t-test (Mann–Whitney U and bootstrap CI alongside)", statistic=_f(t, 4), p_value=_f(p, 8),
                   estimate={"A": _f(xa.mean(), 4), "B": _f(xb.mean(), 4)},
                   difference=_f(xb.mean() - xa.mean(), 4),
                   difference_ci=[_f(np.percentile(boots, 100 * alpha / 2), 4), _f(np.percentile(boots, 100 * (1 - alpha / 2)), 4)],
                   relative_lift=_f((xb.mean() - xa.mean()) / xa.mean() if xa.mean() else None, 5),
                   effect_size={"cohens_d": _f(d, 4)}, achieved_power=_f(power, 4),
                   mann_whitney={"u": _f(u, 2), "p_value": _f(p_u, 8)})
        if mde and pooled:
            out["required_n_per_variant"] = int(math.ceil(TTestIndPower().solve_power(effect_size=mde / pooled, alpha=alpha, power=0.8)))
    out["significant"] = bool(out["p_value"] is not None and out["p_value"] < alpha)
    if out.get("srm", {}).get("mismatch"):
        out["verdict"] = "Invalid: sample-ratio mismatch — fix assignment before reading the result"
    elif out["significant"]:
        out["verdict"] = f"B {'beats' if (out['difference'] or 0) > 0 else 'underperforms'} A (p={out['p_value']:.4g} < {alpha})"
    else:
        out["verdict"] = f"No significant difference (p={out['p_value']:.4g} ≥ {alpha})"
    return out


async def ab_test(metric: str = "conversion", split: str = "hash", group_a: str | None = None,
                  group_b: str | None = None, experiment: str = "default", treatment_share: float = 0.5,
                  alpha: float = ALPHA, mde: float | None = None, since_days: int | None = None) -> dict:
    if metric not in METRICS:
        raise ValueError(f"metric must be one of {METRICS}")
    if split not in SPLITS:
        raise ValueError(f"split must be one of {SPLITS}")
    orders = await orders_frame()
    if orders.empty:
        raise ValueError("no silver orders yet")
    if since_days:
        cutoff = pd.Timestamp(datetime.now(timezone.utc)) - pd.Timedelta(days=since_days)
        orders = orders[orders["order_date"] >= cutoff]
    if split == "hash":
        # randomised per customer ⇒ analyse per customer (orders of one customer are correlated;
        # an order-level test would understate the variance and inflate significance)
        orders = orders.assign(variant=[hash_variant(c, experiment, treatment_share) for c in orders["customer_id"].astype(str)])
        o = orders.assign(converted=(orders["status"] != "cancelled").astype(float),
                          completed=~orders["status"].isin(["cancelled", "unknown"]))
        if metric == "conversion":
            unit = o.groupby(["customer_id", "variant"])["converted"].mean()
        else:
            col = "total_amount" if metric == "order_value" else "units"
            unit = o[o["completed"]].groupby(["customer_id", "variant"])[col].mean()
        orders = unit.rename("value").reset_index().assign(status="n/a")
        expected = treatment_share
        design = (f"randomised: customers hashed into A/B by experiment key '{experiment}' ({treatment_share:.0%} to B); "
                  "analysed per customer")
    else:
        if not group_a or not group_b or group_a == group_b:
            raise ValueError("observational splits need two different group values (group_a, group_b)")
        orders = orders[orders[split].isin([group_a, group_b])].assign(
            variant=lambda d: np.where(d[split] == group_b, "B", "A"))
        expected = None
        design = f"observational: {split}={group_a} (A) vs {split}={group_b} (B) — differences are associations, not causal effects"
    res = await asyncio.to_thread(analyze_ab, orders, metric, alpha, expected, mde)
    res.update({"id": str(uuid.uuid4()), "at": datetime.now(timezone.utc), "split": split, "design": design,
                "experiment": experiment, "groups": {"A": group_a, "B": group_b} if split != "hash" else None})
    await db.ab_tests.insert_one(dict(res))
    return res


async def list_ab_tests(limit: int = 20) -> list[dict]:
    return await db.ab_tests.find({}, {"_id": 0}).sort("at", -1).limit(limit).to_list(limit)


async def latest_tests() -> dict | None:
    return await db.ds_test_runs.find_one({}, {"_id": 0}, sort=[("at", -1)])
