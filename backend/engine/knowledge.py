"""Enterprise Knowledge Graph.

Builds a real node-edge graph from actual database relationships: customers,
products, suppliers, orders, datasets (with medallion lineage), pipeline runs,
incidents, ML models and DataOps agents. Impact analysis is a real BFS over the
stored edges (downstream = what depends on the node, upstream = what it
depends on). Rebuilds mark documents with a build id and clean only stale
documents of previous builds.
"""

from __future__ import annotations

import logging
import uuid
from collections import deque
from datetime import datetime, timezone

from lib.db import db

logger = logging.getLogger(__name__)

LINEAGE = [
    ("bronze_events", "silver_customers"), ("bronze_events", "silver_products"),
    ("bronze_events", "silver_suppliers"), ("bronze_events", "silver_orders"),
    ("bronze_events", "silver_shipments"), ("bronze_events", "silver_payments"),
    ("silver_orders", "gold_daily_metrics"), ("silver_orders", "gold_customer_360"),
    ("silver_shipments", "gold_supplier_scorecard"), ("silver_order_items", "gold_daily_metrics"),
    ("silver_customers", "gold_customer_360"),
]
MODEL_TRAINING_SOURCE = {
    "revenue_forecast": "gold_daily_metrics", "order_value_regressor": "silver_orders",
    "cancellation_classifier": "silver_orders", "customer_segmenter": "gold_customer_360",
    "order_anomaly_detector": "silver_orders",
}


async def rebuild() -> dict:
    build_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    nodes: dict[str, dict] = {}
    edges: list[dict] = []

    def add_node(nid: str, ntype: str, label: str, props: dict | None = None, weight: float = 1.0) -> str:
        key = f"{ntype}:{nid}"
        if key not in nodes:
            nodes[key] = {"id": key, "ref_id": nid, "type": ntype, "label": label[:80],
                          "props": props or {}, "weight": weight, "build_id": build_id}
        return key

    def add_edge(src: str, dst: str, rel: str, weight: float = 1.0) -> None:
        edges.append({"id": f"{src}->{dst}:{rel}", "source": src, "target": dst,
                      "rel": rel, "weight": weight, "build_id": build_id})

    # master data + transactions (bounded slices keep the graph renderable)
    sups = await db.silver_suppliers.find({}, {"id": 1, "name": 1, "region": 1}).to_list(500)
    for s in sups:
        add_node(s["id"], "supplier", s["name"], {"region": s.get("region")})
    prods = await db.silver_products.find({}, {"id": 1, "name": 1, "category": 1, "supplier_id": 1}) \
        .sort("unit_price", -1).limit(150).to_list(150)
    prod_ids = set()
    for p in prods:
        prod_ids.add(p["id"])
        k = add_node(p["id"], "product", p["name"], {"category": p.get("category")})
        if p.get("supplier_id"):
            sk = add_node(p["supplier_id"], "supplier", p["supplier_id"][:18])
            add_edge(k, sk, "supplied_by")
    custs = await db.gold_customer_360.find({}, {"customer_id": 1, "name": 1, "segment": 1, "revenue": 1}) \
        .sort("revenue", -1).limit(60).to_list(60)
    for c in custs:
        add_node(c["customer_id"], "customer", c["name"], {"segment": c.get("segment"), "revenue": c.get("revenue")},
                 weight=float(c.get("revenue", 1)))
    orders = await db.silver_orders.find({}, {"id": 1, "customer_id": 1, "status": 1, "total_amount": 1}) \
        .sort("order_date", -1).limit(150).to_list(150)
    order_ids = set()
    for o in orders:
        order_ids.add(o["id"])
        ok = add_node(o["id"], "order", f"order {o['id'][:13]}…", {"status": o.get("status"),
                                                                   "total": o.get("total_amount")})
        if o.get("customer_id"):
            ck = add_node(o["customer_id"], "customer", o["customer_id"][:18])
            add_edge(ok, ck, "placed_by")
        items = await db.silver_order_items.find({"order_id": o["id"]}, {"product_id": 1}).to_list(10)
        for it in items:
            if it.get("product_id") in prod_ids:
                add_edge(ok, f"product:{it['product_id']}", "contains")

    # datasets + lineage + pipelines
    datasets = await db.datasets.find({}, {"id": 1, "row_count": 1, "layer": 1}).to_list(100)
    for dset in datasets:
        add_node(dset["id"], "dataset", dset["id"], {"layer": dset.get("layer"), "rows": dset.get("row_count")})
    for src, dst in LINEAGE:
        if any(d["id"] == src for d in datasets) and any(d["id"] == dst for d in datasets):
            add_edge(f"dataset:{src}", f"dataset:{dst}", "feeds")
    runs = await db.pipeline_runs.find({}, {"id": 1, "trigger": 1, "status": 1, "started_at": 1}) \
        .sort("started_at", -1).limit(3).to_list(3)
    for r in runs:
        rk = add_node(r["id"], "pipeline", f"run {r['id'][:8]}… ({r.get('trigger')})", {"status": r.get("status")})
        add_edge(rk, "dataset:bronze_events", "wrote")

    # incidents → affected entities
    incs = await db.incidents.find({}, {"id": 1, "kind": 1, "severity": 1, "title": 1,
                                        "entity_type": 1, "entity_id": 1}).sort("detected_at", -1).limit(20).to_list(20)
    for inc in incs:
        ik = add_node(inc["id"], "incident", inc["title"], {"severity": inc.get("severity"), "kind": inc.get("kind")})
        et, eid = inc.get("entity_type"), inc.get("entity_id")
        if et and eid:
            key = {"order": "order", "product": "product", "supplier": "supplier",
                   "dataset": "dataset", "pipeline": "pipeline"}.get(et)
            if key:
                add_edge(ik, f"{key}:{eid}", "affects")

    # ml models → training data
    models = await db.ml_models.find({}, {"id": 1, "name": 1, "task": 1, "status": 1}).to_list(50)
    for m in models:
        mk = add_node(m["id"], "ml_model", m["name"], {"task": m.get("task"), "status": m.get("status")})
        src = MODEL_TRAINING_SOURCE.get(m.get("task", ""))
        if src:
            add_edge(mk, f"dataset:{src}", "trained_on")

    # agents → monitored surfaces
    agents = await db.agents.find({}, {"id": 1, "name": 1, "status": 1}).to_list(20)
    for a in agents:
        ak = add_node(a["id"], "agent", a["name"], {"status": a.get("status")})
        for target in ("dataset:bronze_events", "dataset:silver_orders"):
            add_edge(ak, target, "monitors")

    await db.graph_nodes.delete_many({"build_id": {"$ne": build_id}})
    await db.graph_edges.delete_many({"build_id": {"$ne": build_id}})
    if nodes:
        await db.graph_nodes.insert_many(list(nodes.values()))
    if edges:
        await db.graph_edges.insert_many(edges)
    return {"nodes": len(nodes), "edges": len(edges), "build_id": build_id, "rebuilt_at": now}


async def overview() -> dict:
    nodes = await db.graph_nodes.find({}).to_list(5000)
    edges = await db.graph_edges.find({}).to_list(10000)
    by_type: dict[str, int] = {}
    for n in nodes:
        by_type[n["type"]] = by_type.get(n["type"], 0) + 1
    degree: dict[str, int] = {}
    for e in edges:
        degree[e["source"]] = degree.get(e["source"], 0) + 1
        degree[e["target"]] = degree.get(e["target"], 0) + 1
    hubs = sorted(
        [{"id": n["id"], "label": n["label"], "type": n["type"], "degree": degree.get(n["id"], 0)}
         for n in nodes], key=lambda x: -x["degree"])[:10]
    return {
        "node_count": len(nodes), "edge_count": len(edges), "nodes_by_type": by_type,
        "hubs": hubs,
        "nodes": [{"id": n["id"], "type": n["type"], "label": n["label"],
                   "weight": n.get("weight", 1), "props": n.get("props", {})} for n in nodes],
        "edges": [{"source": e["source"], "target": e["target"], "rel": e["rel"]} for e in edges],
    }


async def neighborhood(node_id: str, depth: int = 1) -> dict:
    edges = await db.graph_edges.find({}).to_list(10000)
    nodes = {n["id"]: n for n in await db.graph_nodes.find({}).to_list(5000)}
    adj: dict[str, list[tuple[str, str]]] = {}
    for e in edges:
        adj.setdefault(e["source"], []).append((e["target"], e["rel"]))
        adj.setdefault(e["target"], []).append((e["source"], e["rel"]))
    depth = max(1, min(3, depth))
    visited = {node_id}
    q = deque([(node_id, 0)])
    found: list[str] = []
    while q:
        cur, d = q.popleft()
        if d >= depth:
            continue
        for nb, rel in adj.get(cur, []):
            if nb not in visited:
                visited.add(nb)
                found.append(nb)
                q.append((nb, d + 1))
    return {
        "center": node_id,
        "nodes": [{"id": nid, "type": nodes[nid]["type"], "label": nodes[nid]["label"],
                   "props": nodes[nid].get("props", {}), "weight": nodes[nid].get("weight", 1)}
                  for nid in visited if nid in nodes],
        "edges": [e for e in edges if e["source"] in visited and e["target"] in visited],
        "depth": depth,
    }


async def impact(node_id: str) -> dict:
    """BFS impact: downstream (what breaks if this changes) and upstream (what it depends on)."""
    edges = await db.graph_edges.find({}).to_list(10000)
    nodes = {n["id"]: n for n in await db.graph_nodes.find({}).to_list(5000)}
    downstream_adj: dict[str, list[str]] = {}
    upstream_adj: dict[str, list[str]] = {}
    for e in edges:
        downstream_adj.setdefault(e["source"], []).append(e["target"])
        upstream_adj.setdefault(e["target"], []).append(e["source"])

    def bfs(adj: dict[str, list[str]], start: str) -> tuple[set[str], list[str]]:
        seen = {start}
        q = deque([start])
        paths: list[str] = []
        while q:
            cur = q.popleft()
            for nb in adj.get(cur, []):
                if nb not in seen:
                    seen.add(nb)
                    paths.append(f"{cur} → {nb}")
                    q.append(nb)
        return seen - {start}, paths[:40]

    downstream, dpaths = bfs(downstream_adj, node_id)
    upstream, upaths = bfs(upstream_adj, node_id)

    def summarize(ids: set[str]) -> dict:
        by_type: dict[str, list[str]] = {}
        for nid in ids:
            n = nodes.get(nid)
            if n:
                by_type.setdefault(n["type"], []).append(n["label"])
        return {"count": len(ids), "by_type": {k: len(v) for k, v in by_type.items()},
                "examples": {k: v[:5] for k, v in by_type.items()}}

    return {"node": node_id,
            "downstream": summarize(downstream), "upstream": summarize(upstream),
            "downstream_paths": dpaths, "upstream_paths": upaths,
            "blast_radius": len(downstream)}
