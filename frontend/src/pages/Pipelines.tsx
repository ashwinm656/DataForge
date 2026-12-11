import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ArrowRight, Play } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { apiGet, apiPost, errorMessage } from "@/lib/api";
import type { PipelineOverview, PipelineRun, QuarantineRow, StreamStatus } from "@/lib/types";
import { Empty, PageHeader, Panel, StatusBadge, TierPill, fmtNum, fmtPct, fmtTime, tdCls, thCls } from "@/components/df/kit";

export default function Pipelines() {
  const qc = useQueryClient();
  const ov = useQuery({ queryKey: ["pipelines"], queryFn: () => apiGet<PipelineOverview>("/pipelines/overview"), refetchInterval: 6000 });
  const stream = useQuery({ queryKey: ["stream"], queryFn: () => apiGet<StreamStatus>("/pipelines/stream"), refetchInterval: 5000 });
  const quarantine = useQuery({ queryKey: ["quarantine"], queryFn: () => apiGet<QuarantineRow[]>("/pipelines/quarantine?limit=25") });
  const run = useMutation({
    mutationFn: (mode: string) => apiPost<PipelineRun>("/pipelines/run", { mode }),
    onSuccess: (r) => { toast.success(`Pipeline ${r.status}: ${fmtNum(r.layers.bronze?.rows_landed)} rows, quality ${r.quality.overall_score ?? "n/a"}`); void qc.invalidateQueries({ queryKey: ["pipelines"] }); void qc.invalidateQueries({ queryKey: ["quarantine"] }); },
    onError: (e) => toast.error(errorMessage(e)),
  });
  const latest = ov.data?.latest_runs.find((r) => r.status === "completed");
  const checks = latest?.quality.checks ?? [];

  return (
    <div>
      <PageHeader eyebrow="Kafka-style stream · Spark-style medallion processing" title="Medallion pipelines"
        description="Events land immutably in Bronze, are cleaned, validated, de-duplicated and quarantined into Silver with pandas, and aggregated into Gold business marts with incremental watermarks."
        actions={<>
          <Button variant="outline" data-testid="pipeline-run-full-btn" disabled={run.isPending} onClick={() => run.mutate("full")}>Full reprocess</Button>
          <Button data-testid="pipeline-run-incremental-btn" disabled={run.isPending} onClick={() => run.mutate("incremental")}><Play className="mr-1.5 size-4" />{run.isPending ? "Running…" : "Run incremental"}</Button>
        </>} />

      <div className="flex flex-col items-stretch gap-3 lg:flex-row lg:items-center" data-testid="medallion-flow">
        {[
          { k: "stream", label: "Event stream", value: stream.data?.events_total, sub: `lag ${fmtNum(stream.data?.consumer_lag ?? 0)} · retained ${fmtNum(stream.data?.stream_retained)}` },
          { k: "bronze", label: "Bronze · raw events", value: ov.data?.layer_rows.bronze, sub: "immutable landing" },
          { k: "silver", label: "Silver · orders", value: ov.data?.layer_rows.silver, sub: `${fmtNum(ov.data?.quarantined_total)} quarantined` },
          { k: "gold", label: "Gold · daily marts", value: ov.data?.layer_rows.gold, sub: "KPIs, 360, scorecards" },
        ].map((s, i, arr) => (
          <div key={s.k} className="flex flex-1 items-center gap-3">
            <div className="relative flex-1 overflow-hidden rounded-lg border border-slate-200 bg-white p-4" data-testid={`flow-stage-${s.k}`}>
              <span className="absolute inset-y-0 left-0 w-1/4 bg-gradient-to-r from-transparent via-sky-500/10 to-transparent animate-forge-scan" />
              {s.k === "stream" ? <span className="font-mono text-[10px] uppercase text-indigo-600">stream</span> : <TierPill layer={s.k} />}
              <p className="mt-2 font-mono text-2xl font-semibold text-slate-900">{fmtNum(s.value)}</p>
              <p className="text-xs text-slate-600">{s.label}</p><p className="font-mono text-[10px] text-slate-500">{s.sub}</p>
            </div>
            {i < arr.length - 1 && <ArrowRight className="hidden size-4 shrink-0 text-slate-500 lg:block" />}
          </div>
        ))}
      </div>

      <div className="mt-5 grid grid-cols-1 gap-5 xl:grid-cols-12">
        <Panel className="xl:col-span-7" title="Data quality gates" subtitle={latest ? `Run ${latest.id.slice(0, 8)} · overall ${latest.quality.overall_score ?? "n/a"}` : "No completed run"} testId="quality-checks-panel">
          {checks.length ? <div className="overflow-x-auto"><table className="w-full">
            <thead><tr>{["Dataset", "Rows", "Complete", "Unique", "Valid", "Ref. integrity", "Score"].map((h) => <th key={h} className={thCls}>{h}</th>)}</tr></thead>
            <tbody>{checks.map((c) => (
              <tr key={c.dataset} data-testid="quality-check-row"><td className={tdCls}>{c.dataset}</td><td className={tdCls}>{fmtNum(c.rows)}</td><td className={tdCls}>{fmtPct(c.completeness)}</td><td className={tdCls}>{fmtPct(c.uniqueness)}</td><td className={tdCls}>{fmtPct(c.validity)}</td><td className={tdCls}>{fmtPct(c.referential_integrity)}</td>
                <td className={tdCls}><span className={c.overall_score >= 0.97 ? "text-emerald-700" : c.overall_score >= 0.9 ? "text-amber-700" : "text-rose-700"}>{c.overall_score.toFixed(3)}</span></td></tr>
            ))}</tbody></table></div> : <Empty text="Run a pipeline to compute quality checks." />}
        </Panel>
        <Panel className="xl:col-span-5" title="Stream topics" subtitle="Retained events per topic" testId="stream-topics-panel">
          {stream.data?.topics.map((t) => {
            const max = Math.max(...(stream.data?.topics.map((x) => x.count) ?? [1]));
            return <div key={t._id} className="mb-2"><div className="flex justify-between font-mono text-[11px]"><span className="text-slate-700">{t._id}</span><span className="text-slate-500">{fmtNum(t.count)}</span></div><div className="mt-1 h-1.5 rounded bg-slate-100"><div className="h-full rounded bg-gradient-to-r from-indigo-500 to-sky-400" style={{ width: `${(t.count / max) * 100}%` }} /></div></div>;
          })}
        </Panel>
      </div>

      <Panel className="mt-5" title="Pipeline runs" testId="pipeline-runs-panel">
        <div className="overflow-x-auto"><table className="w-full">
          <thead><tr>{["Run", "Trigger", "Mode", "Bronze rows", "Silver orders", "Quarantined", "Gold days", "Quality", "Duration", "Status"].map((h) => <th key={h} className={thCls}>{h}</th>)}</tr></thead>
          <tbody>{ov.data?.latest_runs.map((r) => (
            <tr key={r.id} data-testid="pipeline-run-row" className="hover:bg-indigo-50/70"><td className={tdCls}>{r.id.slice(0, 8)}<div className="text-[10px] text-slate-500">{fmtTime(r.started_at)}</div></td><td className={tdCls}>{r.trigger}</td><td className={tdCls}>{r.mode}</td>
              <td className={tdCls}>{fmtNum(r.layers.bronze?.rows_landed)}</td><td className={tdCls}>{fmtNum(r.layers.silver?.orders)}</td><td className={tdCls}>{fmtNum(r.layers.silver?.quarantined)}</td><td className={tdCls}>{fmtNum(r.layers.gold?.dates_written)}</td>
              <td className={tdCls}>{r.quality.overall_score ?? "—"}</td><td className={tdCls}>{r.duration_ms != null ? `${(r.duration_ms / 1000).toFixed(1)}s` : "—"}</td><td className={tdCls}><StatusBadge status={r.status} /></td></tr>
          ))}</tbody></table></div>
      </Panel>

      <div className="mt-5 grid grid-cols-1 gap-5 xl:grid-cols-2">
        <Panel title="Dataset catalog" testId="dataset-catalog-panel">
          {ov.data?.datasets.map((d) => (
            <div key={d.id} className="flex items-center justify-between border-b border-slate-100 py-1.5 text-xs" data-testid="dataset-row"><span className="flex items-center gap-2"><TierPill layer={d.layer} /><span className="font-mono text-slate-700">{d.name}</span>{d.status === "degraded" && <StatusBadge status="degraded" />}</span><span className="font-mono text-slate-500">{fmtNum(d.row_count)} rows</span></div>
          ))}
        </Panel>
        <Panel title="Quarantine" subtitle="Rows rejected by quality gates, with reasons" testId="quarantine-panel">
          {quarantine.data?.length ? quarantine.data.map((q) => (
            <div key={q.id} className="border-b border-slate-100 py-1.5 font-mono text-[11px]" data-testid="quarantine-row"><span className="text-rose-700">{q.reason}</span> <span className="text-slate-500">· {q.topic} · {q.entity_id.slice(0, 18)} · {fmtTime(q.at)}</span></div>
          )) : <Empty text="No quarantined rows — try the 'Data Quality Degradation' scenario or inject a fault in Governance." />}
        </Panel>
      </div>
    </div>
  );
}
