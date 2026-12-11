import { useMemo, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { apiGet, apiPost, errorMessage } from "@/lib/api";
import type { GraphImpact, GraphOverview } from "@/lib/types";
import { Empty, PageHeader, Panel, fmtNum } from "@/components/df/kit";

const COLORS: Record<string, string> = { customer: "#0EA5E9", product: "#10B981", supplier: "#F59E0B", order: "#94A3B8", dataset: "#4F46E5", pipeline: "#8B5CF6", incident: "#DC2626", ml_model: "#EC4899", agent: "#059669" };
const W = 900, H = 560;

// Deterministic force layout (spring + repulsion), computed once per graph build.
function layout(g: GraphOverview, typeFilter: Set<string>) {
  const nodes = g.nodes.filter((n) => typeFilter.has(n.type));
  const idx = new Map(nodes.map((n, i) => [n.id, i]));
  const edges = g.edges.filter((e) => idx.has(e.source) && idx.has(e.target));
  const types = Object.keys(COLORS);
  const pos = nodes.map((n, i) => {
    const a = (types.indexOf(n.type) / types.length) * Math.PI * 2 + (i % 17) * 0.05;
    const r = 120 + (i % 7) * 25;
    return { x: W / 2 + Math.cos(a) * r, y: H / 2 + Math.sin(a) * r };
  });
  for (let it = 0; it < 120; it++) {
    const f = pos.map(() => ({ x: 0, y: 0 }));
    for (let i = 0; i < pos.length; i++) for (let j = i + 1; j < pos.length; j += 1) {
      const dx = pos[i].x - pos[j].x, dy = pos[i].y - pos[j].y; const d2 = Math.max(25, dx * dx + dy * dy);
      if (d2 > 40000) continue;
      const k = 220 / d2; f[i].x += dx * k; f[i].y += dy * k; f[j].x -= dx * k; f[j].y -= dy * k;
    }
    for (const e of edges) {
      const a = idx.get(e.source)!, b = idx.get(e.target)!; const dx = pos[b].x - pos[a].x, dy = pos[b].y - pos[a].y;
      f[a].x += dx * 0.02; f[a].y += dy * 0.02; f[b].x -= dx * 0.02; f[b].y -= dy * 0.02;
    }
    pos.forEach((p, i) => { p.x = Math.min(W - 10, Math.max(10, p.x + f[i].x + (W / 2 - p.x) * 0.005)); p.y = Math.min(H - 10, Math.max(10, p.y + f[i].y + (H / 2 - p.y) * 0.005)); });
  }
  return { nodes, pos, edges, idx };
}

export default function KnowledgeGraph() {
  const qc = useQueryClient();
  const g = useQuery({ queryKey: ["graph"], queryFn: () => apiGet<GraphOverview>("/graph/overview") });
  const [types, setTypes] = useState<Set<string>>(new Set(Object.keys(COLORS)));
  const [sel, setSel] = useState<string | null>(null);
  const impact = useQuery({ queryKey: ["impact", sel], queryFn: () => apiGet<GraphImpact>(`/graph/impact/${encodeURIComponent(sel ?? "")}`), enabled: !!sel });
  const rebuild = useMutation({ mutationFn: () => apiPost<{ nodes: number; edges: number }>("/graph/rebuild"),
    onSuccess: (r) => { toast.success(`Graph rebuilt: ${r.nodes} nodes / ${r.edges} edges`); void qc.invalidateQueries({ queryKey: ["graph"] }); }, onError: (e) => toast.error(errorMessage(e)) });
  const L = useMemo(() => (g.data ? layout(g.data, types) : null), [g.data, types]);
  const selNode = g.data?.nodes.find((n) => n.id === sel);
  const neighbours = useMemo(() => new Set(L?.edges.filter((e) => e.source === sel || e.target === sel).flatMap((e) => [e.source, e.target]) ?? []), [L, sel]);

  return (
    <div>
      <PageHeader eyebrow="Enterprise Knowledge Graph" title="Dependencies & impact"
        description="Built from real database relationships: customers → orders → products → suppliers, dataset lineage across the medallion layers, pipeline runs, incidents, ML models and the agents monitoring them. Click a node for BFS impact analysis."
        actions={<Button variant="outline" data-testid="graph-rebuild-btn" onClick={() => rebuild.mutate()} disabled={rebuild.isPending}>{rebuild.isPending ? "Rebuilding…" : "Rebuild from data"}</Button>} />
      <div className="mb-3 flex flex-wrap gap-2" data-testid="graph-type-filters">
        {Object.entries(COLORS).map(([t, c]) => (
          <button key={t} type="button" data-testid={`graph-filter-${t}`} onClick={() => { const n = new Set(types); if (n.has(t)) n.delete(t); else n.add(t); setTypes(n); }}
            className={`flex items-center gap-1.5 rounded border px-2 py-1 font-mono text-[11px] transition-opacity ${types.has(t) ? "border-slate-300 text-slate-800" : "border-slate-200 text-slate-500 opacity-60"}`}>
            <span className="size-2 rounded-full" style={{ background: c }} />{t} {fmtNum(g.data?.nodes_by_type[t] ?? 0)}
          </button>))}
      </div>
      <div className="grid grid-cols-1 gap-5 xl:grid-cols-12">
        <Panel className="xl:col-span-8" title={`${fmtNum(g.data?.node_count)} nodes · ${fmtNum(g.data?.edge_count)} edges`} testId="graph-canvas-panel">
          {L ? <svg viewBox={`0 0 ${W} ${H}`} className="h-[560px] w-full rounded bg-slate-50" data-testid="graph-canvas">
            {L.edges.map((e, i) => { const a = L.pos[L.idx.get(e.source)!], b = L.pos[L.idx.get(e.target)!]; const hot = sel && (e.source === sel || e.target === sel);
              return <line key={i} x1={a.x} y1={a.y} x2={b.x} y2={b.y} stroke={hot ? "#6366F1" : "#E2E8F0"} strokeWidth={hot ? 1.5 : 0.7} />; })}
            {L.nodes.map((n, i) => { const p = L.pos[i]; const active = n.id === sel || neighbours.has(n.id);
              return <circle key={n.id} cx={p.x} cy={p.y} r={n.id === sel ? 8 : n.type === "dataset" ? 6 : 4} fill={COLORS[n.type] ?? "#94A3B8"} opacity={sel && !active ? 0.25 : 0.95}
                className="cursor-pointer transition-opacity" data-testid={`graph-node-${n.type}`} onClick={() => setSel(n.id)}><title>{`${n.type}: ${n.label}`}</title></circle>; })}
          </svg> : <Empty text="Loading graph…" />}
        </Panel>
        <div className="space-y-5 xl:col-span-4">
          <Panel title="Impact inspector" testId="graph-impact-panel">
            {selNode ? <div>
              <p className="font-mono text-[10px] uppercase text-slate-500">{selNode.type}</p><p className="text-sm text-slate-900" data-testid="graph-selected-label">{selNode.label}</p>
              {impact.data && <div className="mt-3 space-y-3 text-xs">
                <div><p className="font-mono text-[10px] uppercase text-rose-700">Downstream blast radius · {impact.data.downstream.count}</p>
                  <p className="text-slate-600" data-testid="graph-downstream">{Object.entries(impact.data.downstream.by_type).map(([k, v]) => `${v} ${k}`).join(" · ") || "none"}</p></div>
                <div><p className="font-mono text-[10px] uppercase text-indigo-700">Upstream dependencies · {impact.data.upstream.count}</p>
                  <p className="text-slate-600" data-testid="graph-upstream">{Object.entries(impact.data.upstream.by_type).map(([k, v]) => `${v} ${k}`).join(" · ") || "none"}</p></div>
                <ul className="max-h-40 overflow-y-auto font-mono text-[10px] text-slate-500">{impact.data.downstream_paths.slice(0, 12).map((p) => <li key={p} className="truncate">{p}</li>)}</ul>
              </div>}
            </div> : <Empty text="Click a node to analyse its impact." testId="graph-impact-empty" />}
          </Panel>
          <Panel title="Hubs" subtitle="Most connected entities" testId="graph-hubs-panel">
            {g.data?.hubs.map((h) => <button key={h.id} type="button" onClick={() => setSel(h.id)} data-testid="graph-hub-item" className="flex w-full justify-between border-b border-slate-100 py-1.5 text-left text-xs hover:text-indigo-700"><span className="truncate pr-2 text-slate-700">{h.label}</span><span className="font-mono text-slate-500">{h.degree}</span></button>)}
          </Panel>
        </div>
      </div>
    </div>
  );
}
