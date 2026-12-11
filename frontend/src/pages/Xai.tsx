import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Search, Sparkles } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { apiGet, apiPost, apiStream, errorMessage } from "@/lib/api";
import type { Anomaly, Investigation, InvestigationSummary } from "@/lib/types";
import { Empty, PageHeader, Panel, StatusBadge, fmtTime } from "@/components/df/kit";

export default function Xai() {
  const qc = useQueryClient();
  const [selected, setSelected] = useState<string | null>(null);
  const [narrative, setNarrative] = useState("");
  const anomalies = useQuery({ queryKey: ["anomalies"], queryFn: () => apiGet<Anomaly[]>("/xai/anomalies?limit=40") });
  const invs = useQuery({ queryKey: ["investigations"], queryFn: () => apiGet<InvestigationSummary[]>("/xai/investigations") });
  const inv = useQuery({ queryKey: ["investigation", selected], queryFn: () => apiGet<Investigation>(`/xai/investigations/${selected}`), enabled: !!selected });
  const scan = useMutation({ mutationFn: () => apiPost<{ new_anomalies: number }>("/xai/scan"),
    onSuccess: (r) => { toast.success(`${r.new_anomalies} new anomalies`); void qc.invalidateQueries({ queryKey: ["anomalies"] }); }, onError: (e) => toast.error(errorMessage(e)) });
  const investigate = useMutation({ mutationFn: (id: string) => apiPost<Investigation>("/xai/investigate", { anomaly_id: id }),
    onSuccess: (r) => { setSelected(r.id); setNarrative(""); void qc.invalidateQueries({ queryKey: ["investigations"] }); void qc.invalidateQueries({ queryKey: ["anomalies"] }); }, onError: (e) => toast.error(errorMessage(e)) });
  const explain = useMutation({
    mutationFn: async (id: string) => { setNarrative(""); await apiStream(`/xai/investigations/${id}/narrate`, (d) => setNarrative((p) => p + d)); },
    onSuccess: () => void qc.invalidateQueries({ queryKey: ["investigation", selected] }), onError: (e) => toast.error(errorMessage(e)),
  });
  const d = inv.data;
  const text = narrative || d?.ai_narrative || "";

  return (
    <div>
      <PageHeader eyebrow="Explainable AI Investigation Engine" title="Investigate anomalies"
        description="Robust z-score detection over Gold metrics. Each investigation retrieves affected records and correlated signals, separating observed facts (with source collections) from ranked hypotheses. The AI narrative is generated only from that evidence."
        actions={<Button data-testid="xai-scan-btn" onClick={() => scan.mutate()} disabled={scan.isPending}><Search className="mr-1.5 size-4" />Scan for anomalies</Button>} />
      <div className="grid grid-cols-1 gap-5 xl:grid-cols-12">
        <div className="space-y-5 xl:col-span-4">
          <Panel title="Anomaly queue" testId="anomaly-queue-panel">
            <div className="max-h-[420px] space-y-2 overflow-y-auto">
              {anomalies.data?.map((a) => (
                <div key={a.id} className="rounded border border-slate-200 bg-slate-50 p-2.5" data-testid="anomaly-item">
                  <div className="flex items-center justify-between"><span className="font-mono text-xs text-slate-900">{a.metric} · {a.date}</span><StatusBadge status={a.severity} /></div>
                  <p className="mt-1 font-mono text-[11px] text-slate-500">{a.direction} · value {a.value} vs ≈{a.expected_median} · z {a.score}</p>
                  <div className="mt-2 flex items-center justify-between"><StatusBadge status={a.status} /><Button size="xs" variant="outline" data-testid="anomaly-investigate-btn" disabled={investigate.isPending} onClick={() => investigate.mutate(a.id)}>Investigate</Button></div>
                </div>
              ))}
              {!anomalies.data?.length && <Empty text="No anomalies yet — run a scan." testId="anomaly-empty" />}
            </div>
          </Panel>
          <Panel title="Past investigations" testId="investigations-panel">
            {invs.data?.map((i) => <button key={i.id} type="button" data-testid="investigation-item" onClick={() => { setSelected(i.id); setNarrative(""); }} className="block w-full border-b border-slate-100 py-1.5 text-left text-xs transition-colors hover:text-indigo-700"><span className="font-mono text-slate-700">{i.metric} · {i.date}</span><span className="block truncate text-slate-500">{i.top_hypothesis}</span></button>)}
          </Panel>
        </div>
        <div className="xl:col-span-8">
          {d ? (
            <div className="space-y-5" data-testid="investigation-workspace">
              <Panel title={`Investigation · ${d.metric} on ${d.date}`} subtitle={`${d.affected_record_count} affected records · ${fmtTime(d.created_at)}`}
                actions={<Button size="sm" data-testid="xai-explain-btn" disabled={explain.isPending} onClick={() => explain.mutate(d.id)}><Sparkles className="mr-1.5 size-4" />{explain.isPending ? "Explaining…" : "AI explanation"}</Button>}>
                <h4 className="mb-2 font-mono text-[10px] uppercase tracking-[0.14em] text-emerald-600">Observed facts · database records</h4>
                <ul className="space-y-2" data-testid="xai-facts">{d.facts.map((f, i) => (
                  <li key={i} className="rounded border border-emerald-200 bg-emerald-50/60 p-2.5 text-xs">
                    <p className="text-slate-800">{f.fact}</p><p className="mt-0.5 font-mono text-[10px] text-slate-500">source: {f.source}</p>
                    {f.regions && <p className="mt-1 font-mono text-[10px] text-slate-600">{f.regions.map((r) => `${r.region} ${r.vs_window_avg_pct > 0 ? "+" : ""}${r.vs_window_avg_pct}%`).join(" · ")}</p>}
                    {f.sample_ids && <p className="mt-1 truncate font-mono text-[10px] text-slate-500">ids: {f.sample_ids.slice(0, 4).join(", ")}…</p>}
                  </li>))}</ul>
                <h4 className="mb-2 mt-4 font-mono text-[10px] uppercase tracking-[0.14em] text-amber-600">AI-inferred hypotheses · not facts</h4>
                <ul className="space-y-2" data-testid="xai-hypotheses">{d.hypotheses.map((h) => (
                  <li key={h.hypothesis} className="rounded border border-amber-200 bg-amber-50/60 p-2.5 text-xs">
                    <div className="flex justify-between"><span className="text-slate-800">{h.hypothesis}</span><span className="font-mono text-amber-700">{Math.round(h.confidence * 100)}%</span></div>
                    <p className="mt-0.5 text-[11px] text-slate-500">basis: {h.basis} {h.evidence.length > 0 && `· evidence: ${h.evidence.join(", ")}`}</p>
                  </li>))}</ul>
              </Panel>
              <Panel title="AI narrative" subtitle="Generated strictly from the evidence above" testId="xai-narrative-panel">
                {text ? <p className="whitespace-pre-wrap text-sm leading-relaxed text-slate-700" data-testid="xai-narrative-text">{text}</p> : <Empty text="Press 'AI explanation' to generate a diagnosis." />}
              </Panel>
            </div>
          ) : <Empty text="Pick an anomaly and press Investigate." testId="investigation-empty" />}
        </div>
      </div>
    </div>
  );
}
