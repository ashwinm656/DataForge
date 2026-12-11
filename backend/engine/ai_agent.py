"""AI Analyst: a tool-using agent grounded in platform data.

Loop (when an LLM is configured via LLM_API_KEY):
    question → model picks a tool (JSON) → tool runs against Mongo / lake / warehouse /
    model registry → observation appended → … → final answer citing tool calls [T1], [T2].
Fallback (no key, or the model misbehaves): a deterministic planner chooses the tools
from the question's intent and composes the answer from the same observations.

Grounding: every number with ≥3 significant digits in the final answer is checked
against the tool observations; unmatched numbers are reported as `ungrounded_numbers`.
"""

from __future__ import annotations

import json
import logging
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable

from lib.db import db
from lib.dates import today_iso
from engine import narrate

logger = logging.getLogger(__name__)

MAX_STEPS = 6
OBS_CHARS = 3500


def _j(v: Any) -> Any:
    return json.loads(json.dumps(v, default=str))


# ------------------------------------------------------------------ tools
async def t_get_kpis(days: int = 7) -> dict:
    days = max(1, min(90, int(days)))
    rows = await db.gold_daily_metrics.find({"date": {"$lt": today_iso()}}, {"_id": 0}).sort("date", -1).limit(days * 2).to_list(days * 2)
    cur, prev = rows[:days], rows[days:days * 2]

    def agg(rs):
        if not rs:
            return {}
        rev = sum(r.get("revenue", 0) for r in rs)
        orders = sum(r.get("orders_total", 0) for r in rs)
        completed = sum(r.get("orders_completed", 0) for r in rs)
        canc = sum(r.get("orders_cancelled", 0) for r in rs)
        ot = [r["on_time_rate"] for r in rs if r.get("on_time_rate") is not None]
        return {"from": rs[-1]["date"], "to": rs[0]["date"], "revenue": round(rev, 2), "orders": orders,
                "aov": round(rev / completed, 2) if completed else None,
                "cancellation_rate": round(canc / orders, 4) if orders else None,
                "on_time_rate": round(sum(ot) / len(ot), 4) if ot else None}

    c, p = agg(cur), agg(prev)
    change = {k: round((c[k] - p[k]) / p[k] * 100, 2) for k in ("revenue", "orders", "aov")
              if c.get(k) is not None and p.get(k)}
    return {"window_days": days, "current": c, "previous": p, "pct_change": change, "source": "gold_daily_metrics"}


async def t_list_anomalies(status: str = "open", limit: int = 8) -> dict:
    q = {"status": status} if status in ("open", "investigating", "resolved") else {}
    rows = await db.anomalies.find(q, {"_id": 0}).sort([("date", -1)]).limit(max(1, min(20, int(limit)))).to_list(20)
    return {"anomalies": [{k: a.get(k) for k in ("id", "metric", "date", "value", "expected_median", "score", "severity",
                                                   "direction", "status")} for a in rows],
            "source": "anomalies (robust z-score over gold_daily_metrics)"}


async def t_investigate_anomaly(anomaly_id: str) -> dict:
    from engine import detect

    inv = await db.investigations.find_one({"anomaly_id": anomaly_id}, {"_id": 0}, sort=[("created_at", -1)])
    if not inv:
        inv = await detect.investigate(anomaly_id)
    return {"investigation_id": inv.get("id"), "metric": inv.get("metric"), "date": inv.get("date"),
            "affected_records": inv.get("affected_record_count"),
            "facts": [{"fact": f.get("fact"), "source": f.get("source")} for f in inv.get("facts", [])][:10],
            "hypotheses": [{k: h.get(k) for k in ("hypothesis", "confidence", "basis", "evidence")}
                           for h in inv.get("hypotheses", [])][:6],
            "note": "facts are aggregated from the named collections; hypotheses are rule-ranked inferences"}


async def t_pipeline_health() -> dict:
    from engine import stream

    runs = await db.pipeline_runs.find({"status": {"$ne": "noop"}}, {"_id": 0, "id": 1, "status": 1, "engine": 1, "trigger": 1,
                                                                    "started_at": 1, "duration_ms": 1, "quality.overall_score": 1,
                                                                    "layers.silver.quarantined": 1, "error": 1}) \
        .sort("started_at", -1).limit(5).to_list(5)
    reasons = await db.quarantine.aggregate([{"$group": {"_id": "$reason", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}]).to_list(10)
    st = await stream.stream_overview()
    open_faults = await db.quality_faults.count_documents({"status": "injected"})
    return {"recent_runs": runs, "quarantine_by_reason": {r["_id"]: r["n"] for r in reasons},
            "stream": {"backend": st.get("backend"), "consumer_lag": st.get("consumer_lag"), "events_total": st.get("events_total")},
            "unrecovered_faults": open_faults, "source": "pipeline_runs, quarantine, stream_status, quality_faults"}


async def t_model_status() -> dict:
    models = await db.ml_models.find({"status": {"$ne": "superseded"}}, {"_id": 0, "name": 1, "task": 1, "algorithm": 1,
                                                                        "version": 1, "status": 1, "metrics": 1,
                                                                        "drift_latest.overall_psi": 1, "monitoring_latest": 1}).to_list(20)
    exps = await db.ml_experiments.find({}, {"_id": 0, "task": 1, "at": 1, "champion": 1, "primary_metric": 1,
                                             "champion_metric": 1, "baseline_metric": 1, "promoted": 1}).sort("at", -1).limit(5).to_list(5)
    return {"active_models": models, "recent_experiments": exps, "source": "ml_models, ml_experiments (MLflow-tracked)"}


async def t_segment_breakdown(dimension: str = "region", days: int = 30) -> dict:
    if dimension not in ("region", "channel", "status"):
        dimension = "region"
    since = datetime.now(timezone.utc) - timedelta(days=max(1, min(365, int(days))))
    rows = await db.silver_orders.aggregate([
        {"$match": {"order_date": {"$gte": since}}},
        {"$group": {"_id": f"${dimension}", "orders": {"$sum": 1}, "revenue": {"$sum": "$total_amount"},
                    "cancelled": {"$sum": {"$cond": [{"$eq": ["$status", "cancelled"]}, 1, 0]}}}},
        {"$sort": {"revenue": -1}}]).to_list(20)
    return {"dimension": dimension, "days": days, "source": "silver_orders",
            "rows": [{"value": r["_id"], "orders": r["orders"], "revenue": round(r["revenue"], 2),
                      "cancellation_rate": round(r["cancelled"] / r["orders"], 4) if r["orders"] else None} for r in rows]}


async def t_supplier_risk(limit: int = 5) -> dict:
    rows = await db.gold_supplier_scorecard.find({}, {"_id": 0}).sort("on_time_rate", 1).limit(max(1, min(20, int(limit)))).to_list(20)
    return {"worst_on_time_suppliers": rows, "source": "gold_supplier_scorecard"}


async def t_sql_report(name: str) -> dict:
    from engine import warehouse

    if not warehouse.enabled():
        return {"error": "warehouse not configured", "available": False}
    rep = await warehouse.run_report(name)
    return {"report": name, "title": rep["title"], "rows": rep["rows"][:25], "row_count": rep["row_count"],
            "source": "PostgreSQL star schema (dw.*)"}


async def t_lineage_impact(node_id: str) -> dict:
    from engine import knowledge

    res = await knowledge.impact(node_id)
    return {"node": node_id, "blast_radius": res.get("blast_radius"), "downstream": res.get("downstream"),
            "upstream": res.get("upstream"), "downstream_paths": res.get("downstream_paths", [])[:15],
            "source": "graph_nodes / graph_edges (BFS)"}


async def t_latest_statistics() -> dict:
    doc = await db.ds_test_runs.find_one({}, {"_id": 0}, sort=[("at", -1)])
    if not doc:
        return {"available": False, "hint": "run the hypothesis battery in Data Science Studio"}
    return {"at": doc["at"], "tests": [{k: t.get(k) for k in ("id", "question", "p_adjusted", "significant", "effect_size")}
                                       for t in doc["tests"]], "source": "ds_test_runs (SciPy / statsmodels)"}


TOOLS: dict[str, dict] = {
    "get_kpis": {"fn": t_get_kpis, "args": {"days": "int, window length (default 7)"},
                 "desc": "Revenue, orders, AOV, cancellation and on-time rate for the last N completed days vs the N before."},
    "list_anomalies": {"fn": t_list_anomalies, "args": {"status": "open|resolved|all", "limit": "int"},
                       "desc": "Detected KPI anomalies (robust z-scores) with severity and direction."},
    "investigate_anomaly": {"fn": t_investigate_anomaly, "args": {"anomaly_id": "id from list_anomalies"},
                            "desc": "Root-cause workspace for one anomaly: observed facts with sources + ranked hypotheses."},
    "pipeline_health": {"fn": t_pipeline_health, "args": {},
                        "desc": "Recent pipeline runs, quality scores, quarantine reasons, stream lag, unrecovered faults."},
    "model_status": {"fn": t_model_status, "args": {},
                     "desc": "Active ML models, metrics, drift / monitoring status and recent MLflow experiments."},
    "segment_breakdown": {"fn": t_segment_breakdown, "args": {"dimension": "region|channel|status", "days": "int"},
                          "desc": "Orders, revenue and cancellation rate split by a dimension over the last N days."},
    "supplier_risk": {"fn": t_supplier_risk, "args": {"limit": "int"},
                      "desc": "Suppliers with the worst on-time delivery (gold supplier scorecard)."},
    "sql_report": {"fn": t_sql_report, "args": {"name": "monthly_revenue_by_region|category_margin|cohort_retention|"
                                                        "supplier_otif|channel_segment_cancellation|rfm_scores|weekday_profile"},
                   "desc": "Run a named analytical SQL report on the Postgres star schema (if configured)."},
    "lineage_impact": {"fn": t_lineage_impact, "args": {"node_id": "graph node id, e.g. dataset:silver_orders"},
                       "desc": "Upstream/downstream impact of a dataset, model or entity in the knowledge graph."},
    "latest_statistics": {"fn": t_latest_statistics, "args": {},
                          "desc": "Latest hypothesis-test battery results (FDR-corrected)."},
}


async def call_tool(name: str, args: dict) -> dict:
    if name not in TOOLS:
        return {"error": f"unknown tool {name}"}
    fn: Callable[..., Awaitable[dict]] = TOOLS[name]["fn"]
    try:
        clean = {k: v for k, v in (args or {}).items() if k in TOOLS[name]["args"]}
        return _j(await fn(**clean))
    except Exception as exc:
        logger.warning("tool %s failed: %s", name, exc)
        return {"error": str(exc)[:300]}


# ------------------------------------------------------------------ grounding
_NUM = re.compile(r"(?<![\w.])-?\d[\d,]*(?:\.\d+)?%?")


def _numbers(text: str) -> list[str]:
    out = []
    for m in _NUM.findall(text):
        raw = m.rstrip("%").replace(",", "")
        digits = raw.lstrip("-").replace(".", "").lstrip("0")
        if len(digits) >= 3 and not re.fullmatch(r"(19|20)\d\d", raw):  # skip years
            out.append(m)
    return out


def grounding(answer: str, observations: list[dict]) -> dict:
    corpus = json.dumps(observations, default=str)
    values: list[float] = []
    for m in re.findall(r"-?\d+(?:\.\d+)?", corpus):
        try:
            values.append(float(m))
        except ValueError:
            pass
    ungrounded = []
    nums = _numbers(answer)
    for n in nums:
        pct = n.endswith("%")
        v = float(n.rstrip("%").replace(",", ""))
        candidates = [v, v / 100] if pct else [v]
        ok = any(any(abs(c - x) <= max(0.006 * abs(x), 0.0051) for x in values) for c in candidates)
        if not ok:
            ungrounded.append(n)
    return {"numbers_checked": len(nums), "ungrounded_numbers": ungrounded,
            "grounded_ratio": round(1 - len(ungrounded) / len(nums), 3) if nums else 1.0}


# ------------------------------------------------------------------ deterministic planner
def plan(question: str) -> list[tuple[str, dict]]:
    q = question.lower()
    steps: list[tuple[str, dict]] = []
    if re.search(r"anomal|spike|drop|why|root cause|investigat|unusual|explain", q):
        steps += [("list_anomalies", {"status": "open", "limit": 5}), ("get_kpis", {"days": 7})]
    if re.search(r"pipeline|quality|quarantine|lag|stream|fault|bronze|silver|gold", q):
        steps.append(("pipeline_health", {}))
    if re.search(r"model|ml\b|drift|forecast|predict|xgboost|mlflow|champion", q):
        steps.append(("model_status", {}))
    if re.search(r"supplier|delay|shipment|on.time|logistic|carrier", q):
        steps += [("supplier_risk", {"limit": 5}), ("get_kpis", {"days": 7})]
    if re.search(r"region|channel|segment|breakdown|where", q):
        dim = "channel" if "channel" in q else "region"
        steps.append(("segment_breakdown", {"dimension": dim, "days": 30}))
    if re.search(r"significan|hypothes|statistic|test", q):
        steps.append(("latest_statistics", {}))
    if re.search(r"revenue|kpi|sales|orders|performance|how (are|is)|summary|overview", q) or not steps:
        steps += [("get_kpis", {"days": 7}), ("segment_breakdown", {"dimension": "region", "days": 30})]
    seen, out = set(), []
    for s in steps:
        key = (s[0], json.dumps(s[1], sort_keys=True))
        if key not in seen:
            seen.add(key)
            out.append(s)
    return out[:5]


def compose(question: str, steps: list[dict]) -> str:
    """Deterministic answer assembled only from observations (each sentence cites its tool call)."""
    lines = [f"Answer to: “{question}” (deterministic analyst — no LLM was used)."]
    for s in steps:
        r, ref = s["result"], f"[{s['id']}]"
        if "error" in r:
            lines.append(f"- {s['tool']} failed: {r['error']} {ref}")
            continue
        if s["tool"] == "get_kpis" and r.get("current"):
            c, ch = r["current"], r.get("pct_change", {})
            lines.append(f"- Last {r['window_days']} days ({c['from']} → {c['to']}): revenue {c['revenue']:,.2f}"
                         f"{f' ({ch['revenue']:+.2f}% vs prior)' if 'revenue' in ch else ''}, {c['orders']} orders, "
                         f"AOV {c['aov']}, cancellation rate {c['cancellation_rate']}, on-time rate {c['on_time_rate']} {ref}")
        elif s["tool"] == "list_anomalies":
            an = r.get("anomalies", [])
            if an:
                top = an[0]
                lines.append(f"- {len(an)} open anomalies; most recent: {top['metric']} on {top['date']} = {top['value']} vs expected "
                             f"≈{top['expected_median']} (z = {top['score']}, {top['severity']}) {ref}")
            else:
                lines.append(f"- No open anomalies {ref}")
        elif s["tool"] == "investigate_anomaly":
            for f in r.get("facts", [])[:3]:
                lines.append(f"- Fact ({f['source']}): {f['fact']} {ref}")
            for h in r.get("hypotheses", [])[:2]:
                lines.append(f"- Hypothesis (confidence {h.get('confidence')}): {h.get('hypothesis')} — {h.get('basis')} {ref}")
        elif s["tool"] == "pipeline_health":
            runs = r.get("recent_runs", [])
            if runs:
                last = runs[0]
                lines.append(f"- Latest pipeline run: {last.get('status')} ({last.get('engine', 'pandas')}), quality "
                             f"{(last.get('quality') or {}).get('overall_score')} {ref}")
            if r.get("quarantine_by_reason"):
                reason, n = next(iter(r["quarantine_by_reason"].items()))
                lines.append(f"- Top quarantine reason: {reason} ({n} rows); stream lag {r['stream'].get('consumer_lag')} {ref}")
        elif s["tool"] == "model_status":
            for m in r.get("active_models", [])[:5]:
                lines.append(f"- {m['name']} v{m.get('version')} ({m.get('algorithm')}): status {m.get('status')} {ref}")
        elif s["tool"] == "segment_breakdown":
            rows = r.get("rows", [])[:4]
            if rows:
                parts = ", ".join(f"{x['value']} {x['revenue']:,.2f}" for x in rows)
                lines.append(f"- Revenue by {r['dimension']} (last {r['days']} days): {parts} {ref}")
        elif s["tool"] == "supplier_risk":
            for sp in r.get("worst_on_time_suppliers", [])[:3]:
                lines.append(f"- Supplier {sp.get('name')} ({sp.get('region')}): on-time {sp.get('on_time_rate')} over "
                             f"{sp.get('shipments')} shipments {ref}")
        elif s["tool"] == "latest_statistics" and r.get("tests"):
            sig = [t["question"] for t in r["tests"] if t.get("significant")]
            lines.append(f"- {len(sig)} of {len(r['tests'])} hypothesis tests significant at FDR 5% {ref}")
        else:
            lines.append(f"- {s['tool']}: {json.dumps(r, default=str)[:300]} {ref}")
    return "\n".join(lines)


# ------------------------------------------------------------------ LLM loop
def _system_prompt() -> str:
    tools = "\n".join(f"- {n}({', '.join(f'{k}: {v}' for k, v in t['args'].items())}): {t['desc']}" for n, t in TOOLS.items())
    return (
        "You are DATAFORGE's data analyst agent. You answer ONLY from tool observations — never from prior knowledge.\n"
        f"Tools:\n{tools}\n\n"
        "Reply with exactly one JSON object per turn, no prose around it:\n"
        '  {"thought": "<short>", "tool": "<name>", "args": {...}}   to call a tool, or\n'
        '  {"final": "<answer in markdown>"}                            when done.\n'
        "In the final answer, cite the observation behind every claim as [T1], [T2] … (the ids given to you). "
        "Copy numbers exactly as observed. If the observations cannot answer the question, say so. "
        f"Use at most {MAX_STEPS} tool calls. For 'why' questions about a metric, list anomalies, then investigate one."
    )


def _parse(text: str) -> dict | None:
    text = text.strip()
    text = re.sub(r"^```(?:json)?|```$", "", text, flags=re.MULTILINE).strip()
    start = text.find("{")
    if start < 0:
        return None
    depth = 0
    for i in range(start, len(text)):
        depth += {"{": 1, "}": -1}.get(text[i], 0)
        if depth == 0:
            try:
                return json.loads(text[start:i + 1])
            except ValueError:
                return None
    return None


async def _llm_loop(question: str, steps: list[dict]) -> str | None:
    transcript = f"Question: {question}\n"
    for _ in range(MAX_STEPS + 1):
        reply = await narrate.complete(_system_prompt(), transcript)
        if reply is None:
            return None
        msg = _parse(reply)
        if msg is None:
            transcript += "\n(System: your last reply was not valid JSON. Reply with one JSON object.)\n"
            continue
        if "final" in msg:
            return str(msg["final"])
        if len(steps) >= MAX_STEPS:
            transcript += "\n(System: tool budget exhausted — give the final answer now.)\n"
            continue
        tool, args = str(msg.get("tool", "")), msg.get("args") or {}
        sid = f"T{len(steps) + 1}"
        t0 = time.perf_counter()
        result = await call_tool(tool, args if isinstance(args, dict) else {})
        steps.append({"id": sid, "tool": tool, "args": args, "thought": msg.get("thought"), "result": result,
                      "ms": int((time.perf_counter() - t0) * 1000)})
        transcript += f"\nAssistant called {tool}({json.dumps(args)}) → [{sid}]\nObservation [{sid}]: " \
                      f"{json.dumps(result, default=str)[:OBS_CHARS]}\n"
    return None


async def ask(question: str, use_llm: bool = True) -> dict:
    question = question.strip()[:2000]
    if not question:
        raise ValueError("question is empty")
    started = datetime.now(timezone.utc)
    steps: list[dict] = []
    answer, mode = None, "deterministic"
    if use_llm and narrate.llm_available():
        answer = await _llm_loop(question, steps)
        mode = "llm" if answer else "deterministic"
    if answer is None:
        steps = []
        for tool, args in plan(question):
            t0 = time.perf_counter()
            result = await call_tool(tool, args)
            steps.append({"id": f"T{len(steps) + 1}", "tool": tool, "args": args, "thought": "planned from question intent",
                          "result": result, "ms": int((time.perf_counter() - t0) * 1000)})
            if tool == "list_anomalies" and result.get("anomalies"):
                aid = result["anomalies"][0]["id"]
                t0 = time.perf_counter()
                inv = await call_tool("investigate_anomaly", {"anomaly_id": aid})
                steps.append({"id": f"T{len(steps) + 1}", "tool": "investigate_anomaly", "args": {"anomaly_id": aid},
                              "thought": "root-cause the most recent open anomaly", "result": inv,
                              "ms": int((time.perf_counter() - t0) * 1000)})
        answer = compose(question, steps)
    cited = sorted(set(re.findall(r"\[(T\d+)\]", answer)))
    valid_ids = {s["id"] for s in steps}
    doc = {"id": str(uuid.uuid4()), "at": started, "question": question, "mode": mode, "answer": answer,
           "steps": steps, "citations": cited, "invalid_citations": [c for c in cited if c not in valid_ids],
           "grounding": grounding(answer, [s["result"] for s in steps]),
           "duration_ms": int((datetime.now(timezone.utc) - started).total_seconds() * 1000)}
    await db.ai_sessions.insert_one(dict(doc))
    return _j(doc)


async def history(limit: int = 20) -> list[dict]:
    rows = await db.ai_sessions.find({}, {"_id": 0, "steps.result": 0}).sort("at", -1).limit(limit).to_list(limit)
    return _j(rows)


def tool_catalog() -> list[dict]:
    return [{"name": n, "description": t["desc"], "args": t["args"]} for n, t in TOOLS.items()]
