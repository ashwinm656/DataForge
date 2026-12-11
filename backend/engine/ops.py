"""Autonomous DataOps Agents.

Four specialized agents monitor and operate the real platform — every finding is
computed from persisted data (pipeline runs, quality scores, consumer lag,
incidents, injected faults) and every action executes a real backend effect:

- pipeline_monitor     — run health, consumer lag, duration breaches
- data_quality         — quality scores, quarantine spikes
- incident_investigator— open incidents, anomaly scanning
- recovery             — fault detection and recovery playbooks

Low/medium-impact actions auto-execute; HIGH-impact actions (quarantine dataset,
resolve incident, recovery playbook, model retrain) are parked as
pending_approval until an operator approves or rejects them — every decision is
written to the audit log.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone

from lib.db import db
from engine import detect, medallion, ml, stream

logger = logging.getLogger(__name__)

AGENT_DEFS = [
    {"id": "pipeline_monitor", "name": "Pipeline Monitor", "interval_seconds": 90,
     "focus": "pipeline runs, consumer lag, throughput"},
    {"id": "data_quality", "name": "Data Quality Sentinel", "interval_seconds": 150,
     "focus": "quality scores, quarantine rate"},
    {"id": "incident_investigator", "name": "Incident Investigator", "interval_seconds": 210,
     "focus": "open incidents, anomaly correlation"},
    {"id": "recovery", "name": "Recovery Agent", "interval_seconds": 300,
     "focus": "fault recovery playbooks"},
]

HIGH_IMPACT = {"quarantine_dataset", "resolve_incident", "recovery_playbook", "retrain_model"}


async def ensure_agents() -> None:
    now = datetime.now(timezone.utc)
    for d in AGENT_DEFS:
        await db.agents.update_one(
            {"id": d["id"]},
            {"$setOnInsert": {**d, "status": "idle", "runs": 0, "last_run_at": None, "created_at": now}},
            upsert=True)


async def _audit(actor: str, action: str, target: str, detail: str) -> None:
    await db.audit_log.insert_one({
        "id": str(uuid.uuid4()), "at": datetime.now(timezone.utc),
        "actor": actor, "action": action, "target": target, "detail": detail,
    })


async def _propose(agent_id: str, run_id: str, kind: str, title: str, detail: str,
                   impact: str, params: dict) -> dict:
    needs_approval = kind in HIGH_IMPACT or impact == "high"
    doc = {
        "id": str(uuid.uuid4()), "agent_id": agent_id, "run_id": run_id,
        "kind": kind, "title": title, "detail": detail, "impact": impact,
        "params": params, "status": "pending_approval" if needs_approval else "auto_executed",
        "proposed_at": datetime.now(timezone.utc), "decided_at": None,
        "decided_by": None, "note": None, "result": None,
    }
    await db.agent_actions.insert_one(dict(doc))
    if not needs_approval:
        try:
            result = await _execute(kind, params)
            await db.agent_actions.update_one({"id": doc["id"]},
                                              {"$set": {"status": "executed", "result": result[:400],
                                                        "decided_at": datetime.now(timezone.utc)}})
            doc["status"], doc["result"] = "executed", result[:400]
        except Exception as exc:
            logger.exception("agent auto-action failed")
            await db.agent_actions.update_one({"id": doc["id"]},
                                              {"$set": {"status": "failed", "result": str(exc)[:400]}})
    else:
        await _audit(f"agent:{agent_id}", "action_proposed", kind,
                     f"{title} — awaiting operator approval (impact={impact})")
    return doc


async def _execute(kind: str, params: dict) -> str:
    if kind in ("rerun_pipeline", "verify_integrity"):
        res = await medallion.run_pipeline(trigger="agent_action")
        return f"pipeline {res['status']}: {res['layers']['bronze']['rows_landed']} rows, quality {res['quality'].get('overall_score')}"
    if kind == "drain_stream":
        moved = 0
        for _ in range(10):
            moved += await stream.drain(2000)
        return f"drained {moved} events into bronze"
    if kind == "quarantine_dataset":
        name = params["dataset"]
        await db.datasets.update_one({"id": name},
                                     {"$set": {"status": "degraded", "status_detail": params.get("reason", "agent quarantine")}})
        await db.incidents.insert_one({
            "id": str(uuid.uuid4()), "kind": "data_quality", "severity": "high",
            "title": f"Dataset {name} quarantined by DataOps agent",
            "detail": params.get("reason", "quality below threshold"),
            "entity_type": "dataset", "entity_id": name, "status": "open",
            "detected_at": datetime.now(timezone.utc), "resolved_at": None,
        })
        await _audit("agent", "dataset_quarantined", name, params.get("reason", ""))
        return f"dataset {name} marked degraded; incident opened"
    if kind == "resolve_incident":
        iid = params["incident_id"]
        await db.incidents.update_one({"id": iid},
                                      {"$set": {"status": "resolved", "resolved_at": datetime.now(timezone.utc)}})
        await _audit("agent", "incident_resolved", iid, params.get("reason", ""))
        return f"incident {iid[:8]} resolved"
    if kind in ("recovery_playbook", "retry_late_arrivals"):
        from engine import recovery

        rep = await recovery.run_playbook(trigger=f"agent:{kind}")
        faults = ", ".join(f"{f['kind']}→{f['status']}" for f in rep["faults"]) or "no open faults"
        return (f"repaired/reprocessed {rep['rows_attempted']} rows {rep['outcome']}; open quarantine "
                f"{rep['open_quarantine_before']}→{rep['open_quarantine_after']}; integrity "
                f"{'passed' if rep['integrity_after']['passed'] else 'FAILED'}; {faults}")
    if kind == "retrain_model":
        model = await ml.train_task(params["task"])
        return f"trained {model['name']} v{model['version']}: {model['metrics']}"
    if kind == "scan_anomalies":
        res = await detect.scan_anomalies()
        return f"anomaly scan found {res.get('new_anomalies', 0)} new anomalies"
    raise ValueError(f"unknown action kind: {kind}")


async def execute_action(action_id: str, approved: bool, decided_by: str, note: str = "") -> dict:
    action = await db.agent_actions.find_one({"id": action_id})
    if not action:
        raise ValueError("action not found")
    if action["status"] not in ("pending_approval",):
        return action
    status = "executed" if approved else "rejected"
    result = None
    if approved:
        try:
            result = (await _execute(action["kind"], action["params"]))[:400]
        except Exception as exc:
            logger.exception("approved action failed")
            status, result = "failed", str(exc)[:400]
    await db.agent_actions.update_one(
        {"id": action_id},
        {"$set": {"status": status, "result": result, "decided_at": datetime.now(timezone.utc),
                  "decided_by": decided_by, "note": note[:400]}})
    await _audit(f"operator:{decided_by[:12]}", "action_approved" if approved else "action_rejected",
                 action["kind"], f"{action['title']} — note: {note[:200]}")
    return await db.agent_actions.find_one({"id": action_id}, {"_id": 0})


# ------------------------------------------------------------------ agent bodies
async def run_agent(agent_id: str, use_llm: bool = False) -> dict:
    bodies = {
        "pipeline_monitor": _agent_pipeline_monitor,
        "data_quality": _agent_data_quality,
        "incident_investigator": _agent_incident_investigator,
        "recovery": _agent_recovery,
    }
    if agent_id not in bodies:
        raise ValueError("unknown agent")
    run_id = str(uuid.uuid4())
    started = datetime.now(timezone.utc)
    findings: list[dict] = []
    actions: list[dict] = []
    try:
        findings, actions = await bodies[agent_id](run_id)
    except Exception as exc:
        logger.exception("agent %s cycle failed", agent_id)
        findings = [{"severity": "high", "title": "Agent cycle error", "detail": str(exc)[:300]}]

    summary = _deterministic_summary(agent_id, findings, actions)
    llm_used = False
    if use_llm and findings:
        from engine import narrate
        prompt = ("Write a 3-sentence operations summary of this DataOps agent cycle. "
                  "Use ONLY the facts provided; do not invent data.\n"
                  f"Agent: {agent_id}\nFindings: {[(f['severity'], f['title']) for f in findings]}\n"
                  f"Actions taken/proposed: {[(a['kind'], a['status']) for a in actions]}")
        summary = await narrate.narrative(
            "You are a precise DataOps operations summarizer for the DATAFORGE platform.",
            prompt, fallback=summary)
        llm_used = summary != _deterministic_summary(agent_id, findings, actions)

    doc = {
        "id": run_id, "agent_id": agent_id, "at": started, "findings": findings,
        "actions": [a["id"] for a in actions], "summary": summary, "llm_used": llm_used,
        "duration_ms": int((datetime.now(timezone.utc) - started).total_seconds() * 1000),
    }
    await db.agent_runs.insert_one(dict(doc))
    await db.agents.update_one({"id": agent_id},
                               {"$set": {"status": "healthy" if not any(f["severity"] in ("high", "critical") for f in findings)
                                         else "attention",
                                         "last_run_at": started, "runs": (await db.agents.find_one({"id": agent_id}) or {}).get("runs", 0) + 1}})
    return doc


def _deterministic_summary(agent_id: str, findings: list[dict], actions: list[dict]) -> str:
    if not findings:
        return f"{agent_id}: no issues detected; platform healthy."
    sev = max((f["severity"] for f in findings), key=lambda s: ["info", "low", "medium", "high", "critical"].index(s))
    auto = [a for a in actions if a["status"] == "executed"]
    pending = [a for a in actions if a["status"] == "pending_approval"]
    parts = [f"{agent_id}: {len(findings)} finding(s), worst severity '{sev}'."]
    if auto:
        parts.append(f"Auto-executed {len(auto)} action(s): {', '.join(a['kind'] for a in auto)}.")
    if pending:
        parts.append(f"{len(pending)} high-impact action(s) awaiting approval: "
                     f"{', '.join(a['title'] for a in pending)}.")
    return " ".join(parts)


async def _agent_pipeline_monitor(run_id: str) -> tuple[list[dict], list[dict]]:
    findings, actions = [], []
    runs = await db.pipeline_runs.find({}).sort("started_at", -1).limit(8).to_list(8)
    failed = [r for r in runs if r.get("status") == "failed"]
    slow = [r for r in runs if r.get("duration_ms", 0) > 90_000 and r.get("status") == "completed"]
    if failed:
        findings.append({"severity": "critical", "title": f"{len(failed)} failed pipeline run(s)",
                         "detail": f"latest: {failed[0].get('error', 'unknown')[:200]}"})
        actions.append(await _propose("pipeline_monitor", run_id, "rerun_pipeline",
                                      "Re-run failed pipeline", "Recover failed Bronze→Silver→Gold processing",
                                      "medium", {"full": False}))
    if slow:
        findings.append({"severity": "medium", "title": f"{len(slow)} slow pipeline run(s) (>90s)",
                         "detail": f"latest {slow[0]['duration_ms']/1000:.0f}s in {slow[0].get('mode')} mode"})
    status = await stream.stream_overview()
    lag = status.get("consumer_lag", 0)
    if lag > 2000:
        findings.append({"severity": "high", "title": f"stream consumer lag at {lag} events",
                         "detail": "events are outpacing the bronze consumer"})
        actions.append(await _propose("pipeline_monitor", run_id, "drain_stream",
                                      "Drain event stream backlog", f"{lag} events waiting",
                                      "low", {}))
    if not runs:
        findings.append({"severity": "medium", "title": "No pipeline runs recorded yet",
                         "detail": "generate data or trigger a pipeline run"})
    if not findings:
        findings.append({"severity": "info", "title": "Pipeline healthy",
                         "detail": f"{len(runs)} recent runs, no failures, lag {lag}"})
    return findings, actions


async def _agent_data_quality(run_id: str) -> tuple[list[dict], list[dict]]:
    findings, actions = [], []
    last = await db.pipeline_runs.find_one({"status": "completed", "quality.overall_score": {"$ne": None}},
                                           sort=[("started_at", -1)])
    score = (last.get("quality") or {}).get("overall_score") if last else None
    if last and score is not None and score < 0.9:
        findings.append({"severity": "critical", "title": f"Data quality score {score}",
                         "detail": f"latest completed run {last['id'][:8]} below 0.9 threshold"})
        actions.append(await _propose("data_quality", run_id, "quarantine_dataset",
                                      "Quarantine silver_orders dataset",
                                      f"quality {score} below 0.9 — hold for review",
                                      "high", {"dataset": "silver_orders", "reason": f"quality score {score}"}))
        actions.append(await _propose("data_quality", run_id, "verify_integrity",
                                      "Re-verify integrity (incremental run)",
                                      "Recompute quality after quarantine", "low", {}))
    elif last:
        findings.append({"severity": "info", "title": f"Data quality {score}",
                         "detail": f"latest run {last['id'][:8]}"})
    hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)
    q_count = await db.quarantine.count_documents({"at": {"$gte": hour_ago}})
    if q_count > 30:
        findings.append({"severity": "high", "title": f"{q_count} rows quarantined in the last hour",
                         "detail": "ingestion defect spike"})
    if q_count:
        reasons = await db.quarantine.aggregate([
            {"$match": {"at": {"$gte": hour_ago}}},
            {"$group": {"_id": "$reason", "n": {"$sum": 1}}},
            {"$sort": {"n": -1}}, {"$limit": 5}]).to_list(5)
        findings.append({"severity": "medium", "title": f"Quarantine activity: {q_count} rows/hr",
                         "detail": ", ".join(f"{r['_id']}: {r['n']}" for r in reasons)})
    return findings, actions


async def _agent_incident_investigator(run_id: str) -> tuple[list[dict], list[dict]]:
    findings, actions = [], []
    open_incidents = await db.incidents.find({"status": "open"}).sort("detected_at", -1).limit(5).to_list(5)
    if open_incidents:
        findings.append({"severity": "high" if any(i["severity"] in ("high", "critical") for i in open_incidents) else "medium",
                         "title": f"{len(open_incidents)} open incident(s)",
                         "detail": "; ".join(i["title"] for i in open_incidents[:3])})
        stale_cut = datetime.now(timezone.utc) - timedelta(hours=48)
        for inc in open_incidents:
            det = inc["detected_at"]
            if det.tzinfo is None:
                det = det.replace(tzinfo=timezone.utc)
            if det < stale_cut:
                actions.append(await _propose("incident_investigator", run_id, "resolve_incident",
                                              f"Resolve stale incident '{inc['title'][:40]}'",
                                              f"open since {det:%Y-%m-%d %H:%M}",
                                              "high", {"incident_id": inc["id"], "reason": "stale"}))
        actions.append(await _propose("incident_investigator", run_id, "scan_anomalies",
                                      "Scan gold metrics for anomalies",
                                      "correlate incidents with metric anomalies", "low", {}))
    anomalies = await db.anomalies.count_documents({"status": "open"})
    if anomalies:
        findings.append({"severity": "medium", "title": f"{anomalies} open anomaly/anomalies",
                         "detail": "awaiting XAI investigation"})
    if not findings:
        findings.append({"severity": "info", "title": "No open incidents or anomalies", "detail": "all clear"})
    return findings, actions


async def _agent_recovery(run_id: str) -> tuple[list[dict], list[dict]]:
    findings, actions = [], []
    faults = await db.quality_faults.find({"status": {"$in": ["injected", "recovery_pending", "recovery_failed"]}}) \
        .sort("injected_at", -1).to_list(10)
    open_q = await db.quarantine.count_documents({"status": {"$in": [None, "open"]}})
    pending = await db.quarantine.count_documents({"status": "pending_retry"})
    if faults or open_q:
        findings.append({"severity": "high",
                         "title": f"{len(faults)} unrecovered fault(s), {open_q} quarantined rows never repaired",
                         "detail": "; ".join(f"{f['kind']} ({f['status']})" for f in faults)[:300] or "quarantine backlog"})
        if not await db.agent_actions.find_one({"kind": "recovery_playbook", "status": "pending_approval"}):
            actions.append(await _propose("recovery", run_id, "recovery_playbook",
                                          "Repair, reprocess and verify quarantined data",
                                          "Trace each quarantined row to Bronze, apply repair rules, re-run Silver rules, "
                                          "recompute Gold, verify integrity; mark faults from evidence", "high",
                                          {"open_rows": open_q, "faults": [f["id"] for f in faults]}))
    elif pending:
        findings.append({"severity": "low", "title": f"{pending} late-arriving rows waiting for their references",
                         "detail": "retrying automatically"})
        actions.append(await _propose("recovery", run_id, "retry_late_arrivals", "Retry late-arriving rows",
                                      "references may have arrived since the last pass", "low", {"rows": pending}))
    failed = await db.pipeline_runs.count_documents({"status": "failed"})
    if failed:
        findings.append({"severity": "high", "title": f"{failed} failed pipeline run(s) need recovery",
                         "detail": "re-running incrementally"})
        actions.append(await _propose("recovery", run_id, "rerun_pipeline",
                                      "Recover failed pipeline runs", "auto-recovery rerun", "medium", {"full": False}))
    if not findings:
        findings.append({"severity": "info", "title": "No faults, quarantine backlog or failed runs",
                         "detail": "recovery agent standing by"})
    return findings, actions


async def list_actions(status: str | None = None, limit: int = 40) -> list[dict]:
    query = {"status": status} if status else {}
    return await db.agent_actions.find(query).sort("proposed_at", -1).limit(limit).to_list(limit)


async def list_runs(agent_id: str | None = None, limit: int = 30) -> list[dict]:
    query = {"agent_id": agent_id} if agent_id else {}
    return await db.agent_runs.find(query).sort("at", -1).limit(limit).to_list(limit)


async def agents_status() -> list[dict]:
    return await db.agents.find({}, {"_id": 0}).sort("id", 1).to_list(20)
