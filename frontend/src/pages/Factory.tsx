import { useEffect, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Play, Radio, Save, XCircle } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Checkbox } from "@/components/ui/checkbox";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { apiGet, apiPost, apiPut, errorMessage } from "@/lib/api";
import type { FactoryConfig, FactoryRun, FactoryStats, Scenario } from "@/lib/types";
import { Empty, LiveDot, PageHeader, Panel, StatCard, StatusBadge, fmtNum, fmtTime, tdCls, thCls } from "@/components/df/kit";

type NumKey = "num_orders" | "num_customers" | "num_products" | "num_suppliers" | "window_days";
const NUM_FIELDS: { key: NumKey; label: string; hint: string }[] = [
  { key: "num_orders", label: "Orders", hint: "10 – 3,000,000" },
  { key: "num_customers", label: "Customers", hint: "50 – 200,000" },
  { key: "num_products", label: "Products", hint: "10 – 20,000" },
  { key: "num_suppliers", label: "Suppliers", hint: "3 – 2,000" },
  { key: "window_days", label: "History window (days)", hint: "30 – 1,460" },
];

export default function Factory() {
  const qc = useQueryClient();
  const cfg = useQuery({ queryKey: ["factory-config"], queryFn: () => apiGet<FactoryConfig>("/factory/config") });
  const scenarios = useQuery({ queryKey: ["scenarios"], queryFn: () => apiGet<Scenario[]>("/factory/scenarios") });
  const runs = useQuery({ queryKey: ["factory-runs"], queryFn: () => apiGet<FactoryRun[]>("/factory/runs?limit=20"), refetchInterval: 3000 });
  const stats = useQuery({ queryKey: ["factory-stats"], queryFn: () => apiGet<FactoryStats>("/factory/stats"), refetchInterval: 5000 });
  const [draft, setDraft] = useState<FactoryConfig | null>(null);
  useEffect(() => { if (cfg.data && !draft) setDraft(cfg.data); }, [cfg.data, draft]);

  const refresh = () => { void qc.invalidateQueries({ queryKey: ["factory-runs"] }); void qc.invalidateQueries({ queryKey: ["factory-stats"] }); void qc.invalidateQueries({ queryKey: ["factory-config"] }); };
  const save = useMutation({ mutationFn: (d: FactoryConfig) => apiPut<FactoryConfig>("/factory/config", d),
    onSuccess: (d) => { setDraft(d); toast.success("Generation config saved"); refresh(); }, onError: (e) => toast.error(errorMessage(e)) });
  const launch = useMutation({ mutationFn: (kind: string) => apiPost<FactoryRun>("/factory/runs", { kind, overrides: draft ?? {} }),
    onSuccess: (r) => { toast.success(`Run ${r.id.slice(0, 8)} queued (seed ${r.seed})`); refresh(); }, onError: (e) => toast.error(errorMessage(e)) });
  const cancel = useMutation({ mutationFn: (id: string) => apiPost<FactoryRun>(`/factory/runs/${id}/cancel`),
    onSuccess: () => { toast("Cancellation requested"); refresh(); }, onError: (e) => toast.error(errorMessage(e)) });
  const continuous = useMutation({ mutationFn: (enabled: boolean) => apiPost<FactoryConfig>("/factory/continuous", { enabled }),
    onSuccess: (d) => { setDraft((p) => (p ? { ...p, continuous: d.continuous } : d)); toast.success(d.continuous.enabled ? "Real-time generation ON" : "Real-time generation OFF"); refresh(); }, onError: (e) => toast.error(errorMessage(e)) });

  const sc = scenarios.data?.find((s) => s.key === draft?.scenario);
  const est = draft ? Math.round(draft.num_orders * 2.85 + draft.num_customers + draft.num_products + draft.num_suppliers) : 0;

  return (
    <div>
      <PageHeader eyebrow="Synthetic Enterprise Data Factory" title="Generate the enterprise"
        description="Reproducible, scenario-driven generation of interconnected suppliers, products, customers, orders, shipments, payments and incidents — published to the event stream and processed through the medallion pipelines."
        actions={<>
          <Button variant="outline" data-testid="factory-save-config-btn" disabled={!draft || save.isPending} onClick={() => draft && save.mutate(draft)}><Save className="mr-1.5 size-4" />Save config</Button>
          <Button data-testid="generate-synthetic-data-btn" disabled={!draft || launch.isPending} onClick={() => launch.mutate("on_demand")}><Play className="mr-1.5 size-4" />Generate now</Button>
        </>} />

      <div className="grid grid-cols-1 gap-4 md:grid-cols-4">
        <StatCard testId="factory-stat-runs" label="Generation runs" value={fmtNum(stats.data?.runs_total)} hint={`${stats.data?.runs_24h ?? 0} today`} />
        <StatCard testId="factory-stat-records" label="Events generated" value={fmtNum(stats.data?.records_generated)} accent="emerald" />
        <StatCard testId="factory-stat-scenario" label="Active scenario" value={sc?.label ?? "—"} accent="amber" />
        <StatCard testId="factory-stat-continuous" label="Real-time stream" value={stats.data?.continuous_enabled ? "LIVE" : "PAUSED"} hint={`${draft?.continuous.orders_per_minute ?? 0} orders/min target`} accent="rose" />
      </div>

      <div className="mt-5 grid grid-cols-1 gap-5 xl:grid-cols-12">
        <Panel className="xl:col-span-5" title="Generation parameters" subtitle="Same seed + config ⇒ identical entity ids and values" testId="factory-config-panel">
          {draft ? (
            <div className="space-y-4">
              <div>
                <Label className="text-xs text-slate-600">Business scenario</Label>
                <Select value={draft.scenario} onValueChange={(v: string) => setDraft({ ...draft, scenario: v })}>
                  <SelectTrigger className="mt-1.5 w-full" data-testid="factory-scenario-select"><SelectValue>{(v) => scenarios.data?.find((s) => s.key === v)?.label ?? String(v)}</SelectValue></SelectTrigger>
                  <SelectContent>{scenarios.data?.map((s) => <SelectItem key={s.key} value={s.key} data-testid={`scenario-option-${s.key}`}>{s.label}</SelectItem>)}</SelectContent>
                </Select>
                {sc && <p className="mt-1.5 text-xs text-slate-500" data-testid="factory-scenario-description">{sc.description}</p>}
              </div>
              <div>
                <Label className="text-xs text-slate-600">Random seed</Label>
                <Input className="mt-1.5 font-mono" value={draft.seed} onChange={(e) => setDraft({ ...draft, seed: e.target.value })} data-testid="factory-seed-input" />
              </div>
              <div className="grid grid-cols-2 gap-3">
                {NUM_FIELDS.map((f) => (
                  <div key={f.key}>
                    <Label className="text-xs text-slate-600">{f.label}</Label>
                    <Input type="number" className="mt-1.5 font-mono" value={draft[f.key]} data-testid={`factory-${f.key.replace(/_/g, "-")}-input`}
                      onChange={(e) => setDraft({ ...draft, [f.key]: Number(e.target.value) })} />
                    <p className="mt-1 font-mono text-[10px] text-slate-500">{f.hint}</p>
                  </div>
                ))}
              </div>
              <p className="rounded border border-slate-200 bg-slate-50 px-3 py-2 font-mono text-[11px] text-slate-600" data-testid="factory-volume-estimate">≈ {fmtNum(est)} events · {est > 300000 ? "bulk batch connector → Bronze" : "event stream → Bronze"}</p>
            </div>
          ) : <Empty text="Loading configuration…" />}
        </Panel>

        <div className="space-y-5 xl:col-span-7">
          <Panel title="Continuous & scheduled generation" testId="factory-modes-panel">
            {draft && (
              <div className="grid gap-4 md:grid-cols-2">
                <div className="rounded border border-slate-200 bg-slate-50 p-3">
                  <div className="flex items-center justify-between"><span className="flex items-center gap-2 text-sm text-slate-900"><Radio className="size-4 text-emerald-600" />Real-time events</span>{draft.continuous.enabled && <LiveDot />}</div>
                  <p className="mt-1 text-xs text-slate-500">Live orders/customers every 10s through the stream; pipelines process them each minute.</p>
                  <div className="mt-3 flex items-center gap-2">
                    <Input type="number" className="h-8 w-24 font-mono" value={draft.continuous.orders_per_minute} data-testid="factory-orders-per-minute-input"
                      onChange={(e) => setDraft({ ...draft, continuous: { ...draft.continuous, orders_per_minute: Number(e.target.value) } })} />
                    <span className="text-xs text-slate-500">orders/min</span>
                    <Button size="sm" className="ml-auto" variant={draft.continuous.enabled ? "destructive" : "default"} data-testid="factory-continuous-toggle-btn"
                      onClick={() => continuous.mutate(!draft.continuous.enabled)} disabled={continuous.isPending}>{draft.continuous.enabled ? "Stop" : "Start"}</Button>
                  </div>
                </div>
                <div className="rounded border border-slate-200 bg-slate-50 p-3">
                  <label className="flex items-center gap-2 text-sm text-slate-900">
                    <Checkbox checked={draft.schedule.enabled} data-testid="factory-schedule-checkbox" onCheckedChange={(c: boolean) => setDraft({ ...draft, schedule: { ...draft.schedule, enabled: c } })} />Scheduled delta runs
                  </label>
                  <div className="mt-3 grid grid-cols-2 gap-2">
                    <div><Label className="text-[10px] text-slate-500">Every (min)</Label><Input type="number" className="h-8 font-mono" value={draft.schedule.interval_minutes} data-testid="factory-schedule-interval-input" onChange={(e) => setDraft({ ...draft, schedule: { ...draft.schedule, interval_minutes: Number(e.target.value) } })} /></div>
                    <div><Label className="text-[10px] text-slate-500">Orders / run</Label><Input type="number" className="h-8 font-mono" value={draft.schedule.orders_per_run} data-testid="factory-schedule-orders-input" onChange={(e) => setDraft({ ...draft, schedule: { ...draft.schedule, orders_per_run: Number(e.target.value) } })} /></div>
                  </div>
                  <p className="mt-2 font-mono text-[10px] text-slate-500">last: {fmtTime(draft.schedule.last_scheduled_at)} · save config to apply</p>
                </div>
              </div>
            )}
          </Panel>

          <Panel title="Run history" subtitle="Live progress of every generation run" testId="factory-runs-panel">
            <div className="max-h-[420px] overflow-auto"><table className="w-full">
              <thead><tr><th className={thCls}>Run</th><th className={thCls}>Kind</th><th className={thCls}>Scenario · seed</th><th className={thCls}>Progress</th><th className={thCls}>Status</th><th className={thCls} /></tr></thead>
              <tbody>{runs.data?.map((r) => {
                const pct = r.progress.events_total ? Math.round((r.progress.events_done / r.progress.events_total) * 100) : r.status === "completed" ? 100 : 0;
                return (
                  <tr key={r.id} data-testid="factory-run-row" className="transition-colors hover:bg-indigo-50/70">
                    <td className={tdCls}>{r.id.slice(0, 8)}<div className="text-[10px] text-slate-500">{fmtTime(r.created_at)}</div></td>
                    <td className={tdCls}>{r.kind}</td>
                    <td className={tdCls}>{r.config.scenario}<div className="max-w-[140px] truncate text-[10px] text-slate-500">{r.seed ?? "live"}</div></td>
                    <td className={tdCls}><div className="h-1.5 w-24 overflow-hidden rounded bg-slate-100"><div className="h-full bg-gradient-to-r from-indigo-500 to-sky-400 transition-[width] duration-500" style={{ width: `${pct}%` }} /></div><div className="mt-1 text-[10px] text-slate-500">{fmtNum(r.stats.events ?? r.progress.events_done)} ev · {r.ingestion_path ?? r.progress.stage}</div></td>
                    <td className={tdCls}><StatusBadge status={r.status} testId="factory-run-status" /></td>
                    <td className={tdCls}>{["queued", "running"].includes(r.status) && <Button size="xs" variant="ghost" data-testid="factory-run-cancel-btn" onClick={() => cancel.mutate(r.id)}><XCircle className="size-3.5" /></Button>}</td>
                  </tr>
                );
              })}</tbody>
            </table>{!runs.data?.length && <Empty text="No runs yet — press Generate now." />}</div>
          </Panel>
        </div>
      </div>
    </div>
  );
}
