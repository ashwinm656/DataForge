import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { apiGet, apiPost, errorMessage } from "@/lib/api";
import type { DriftReport, MlModel } from "@/lib/types";
import { Empty, PageHeader, Panel, StatusBadge, fmtTime } from "@/components/df/kit";

const TASKS = [
  { task: "revenue_forecast", label: "Forecasting" }, { task: "order_value_regressor", label: "Regression" },
  { task: "cancellation_classifier", label: "Classification" }, { task: "customer_segmenter", label: "Clustering" },
  { task: "order_anomaly_detector", label: "Anomaly detection" },
];

export default function MlLab() {
  const qc = useQueryClient();
  const models = useQuery({ queryKey: ["models"], queryFn: () => apiGet<MlModel[]>("/ml/models") });
  const drift = useQuery({ queryKey: ["drift"], queryFn: () => apiGet<DriftReport[]>("/ml/drift?limit=15") });
  const inv = () => { void qc.invalidateQueries({ queryKey: ["models"] }); void qc.invalidateQueries({ queryKey: ["drift"] }); };
  const train = useMutation({ mutationFn: (task: string) => apiPost<MlModel>("/ml/train", { task }),
    onSuccess: (m) => { toast.success(`${m.name} v${m.version} trained`); inv(); }, onError: (e) => toast.error(errorMessage(e)) });
  const check = useMutation({ mutationFn: (id: string) => apiPost<DriftReport>("/ml/drift", { model_id: id }),
    onSuccess: (d) => { toast.success(`Drift ${d.status} (score ${d.overall_psi})`); inv(); }, onError: (e) => toast.error(errorMessage(e)) });

  return (
    <div>
      <PageHeader eyebrow="Self-Evolving ML Laboratory" title="Models that retrain on fresh synthetic data"
        description="Forecasting (damped Holt), regression (OLS), classification (logistic), clustering (k-means++ RFM) and anomaly detection (robust z) implemented on numpy — each with held-out metrics, version history and PSI-based data drift monitoring against its training snapshot." />
      <div className="grid grid-cols-1 gap-5 lg:grid-cols-2 2xl:grid-cols-3">
        {TASKS.map((t) => {
          const m = models.data?.find((x) => x.task === t.task);
          return (
            <Panel key={t.task} title={m?.name ?? t.label} subtitle={m ? `${t.label} · ${m.algorithm}` : t.label} testId={`model-card-${t.task}`}
              actions={m && <StatusBadge status={m.status} testId={`model-status-${t.task}`} />}>
              {m ? <div>
                <div className="grid grid-cols-2 gap-2">{Object.entries(m.metrics).map(([k, v]) => (
                  <div key={k} className="rounded border border-slate-200 bg-slate-50 px-2 py-1.5"><p className="font-mono text-[9px] uppercase text-slate-500">{k.replace(/_/g, " ")}</p>
                    <p className="font-mono text-sm text-slate-900">{v}{m.previous_metrics && typeof m.previous_metrics[k] === "number" && typeof v === "number" && m.previous_metrics[k] !== v && <span className="ml-1 text-[10px] text-slate-500">(was {m.previous_metrics[k]})</span>}</p></div>))}</div>
                {m.extra.segments && <div className="mt-3 space-y-1">{m.extra.segments.map((s) => <p key={s.cluster} className="font-mono text-[10px] text-slate-600">{s.segment}: {s.customers} cust · ${s.avg_revenue} avg</p>)}</div>}
                <p className="mt-3 font-mono text-[10px] text-slate-500">v{m.version} · {m.trained_on.rows} rows · {fmtTime(m.trained_at)}</p>
                <p className="font-mono text-[10px] text-slate-500" data-testid={`model-drift-${t.task}`}>drift: {m.drift_latest ? `${m.drift_latest.status} · score ${m.drift_latest.overall_psi}` : "not checked"}</p>
              </div> : <Empty text="Not trained yet." />}
              <div className="mt-3 flex gap-2">
                <Button size="sm" data-testid={`model-train-btn-${t.task}`} disabled={train.isPending} onClick={() => train.mutate(t.task)}>{m ? "Retrain" : "Train"}</Button>
                {m && <Button size="sm" variant="outline" data-testid={`model-drift-btn-${t.task}`} disabled={check.isPending} onClick={() => check.mutate(m.id)}>Check drift</Button>}
              </div>
            </Panel>
          );
        })}
      </div>
      <Panel className="mt-5" title="Drift monitoring log" subtitle="PSI > 0.10 watch · > 0.25 drifted (forecast uses σ-shift ×0.1)" testId="drift-log-panel">
        {drift.data?.length ? drift.data.map((d) => (
          <div key={d.id} className="flex flex-wrap items-center gap-3 border-b border-slate-100 py-1.5 font-mono text-[11px]" data-testid="drift-row">
            <StatusBadge status={d.status} /><span className="text-slate-700">{models.data?.find((m) => m.id === d.model_id)?.name ?? d.model_id.slice(0, 8)}</span>
            <span className="text-slate-500">score {d.overall_psi}</span><span className="truncate text-slate-500">{Object.entries(d.psi_by_feature).map(([k, v]) => `${k}:${v}`).join(" ")}</span><span className="ml-auto text-slate-500">{fmtTime(d.at)}</span>
          </div>)) : <Empty text="No drift checks yet." />}
      </Panel>
    </div>
  );
}
