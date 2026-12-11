import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "@/lib/recharts";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { apiGet, apiPost, errorMessage } from "@/lib/api";
import type { Simulation } from "@/lib/types";
import { CHART, Empty, PageHeader, Panel, StatCard, fmtDelta, fmtMoney, fmtNum, fmtTime, tooltipStyle } from "@/components/df/kit";

const LEVERS = [
  { key: "demand_change_pct", label: "Demand change", unit: "%", min: -50, max: 100, step: 1 },
  { key: "price_change_pct", label: "Price change", unit: "%", min: -30, max: 30, step: 1 },
  { key: "marketing_spend_per_day", label: "Marketing spend", unit: "$/day", min: 0, max: 20000, step: 500 },
  { key: "supplier_delay_days", label: "Supplier delay", unit: "days", min: 0, max: 14, step: 0.5 },
  { key: "churn_pct", label: "Customer churn", unit: "%/mo", min: 0, max: 20, step: 0.5 },
];

export default function Simulator() {
  const qc = useQueryClient();
  const [params, setParams] = useState<Record<string, number>>({ demand_change_pct: 0, price_change_pct: 5, marketing_spend_per_day: 0, supplier_delay_days: 0, churn_pct: 0 });
  const [horizon, setHorizon] = useState(30);
  const [result, setResult] = useState<Simulation | null>(null);
  const history = useQuery({ queryKey: ["sims"], queryFn: () => apiGet<Simulation[]>("/simulator/list?limit=8") });
  const run = useMutation({
    mutationFn: () => apiPost<Simulation>("/simulator/run", { params, horizon_days: horizon, name: `What-if ${new Date().toLocaleTimeString()}` }),
    onSuccess: (s) => { setResult(s); toast.success("Simulation complete"); void qc.invalidateQueries({ queryKey: ["sims"] }); },
    onError: (e) => toast.error(errorMessage(e)),
  });
  const sim = result ?? history.data?.[0] ?? null;
  const chart = sim ? sim.baseline_daily.map((b, i) => ({ date: b.date.slice(5), baseline: b.revenue, scenario: sim.scenario_daily[i]?.revenue })) : [];

  return (
    <div>
      <PageHeader eyebrow="What-If Scenario Simulator" title="Simulate business conditions"
        description="Projects a baseline from real Gold-layer history (weekday rhythm + trend), then perturbs it with a fitted demand model — price elasticity and delay→cancellation response are estimated from data, falling back to stated assumptions when the data shows no significant relation." />
      <div className="grid grid-cols-1 gap-5 xl:grid-cols-12">
        <Panel className="xl:col-span-4" title="Scenario levers" testId="simulator-levers-panel">
          <div className="space-y-4">
            {LEVERS.map((l) => (
              <div key={l.key}>
                <div className="flex justify-between text-xs"><span className="text-slate-700">{l.label}</span><span className="font-mono text-indigo-700" data-testid={`sim-value-${l.key}`}>{params[l.key]} {l.unit}</span></div>
                <input type="range" min={l.min} max={l.max} step={l.step} value={params[l.key]} data-testid={`sim-slider-${l.key}`} className="mt-1.5 w-full accent-sky-500"
                  onChange={(e) => setParams({ ...params, [l.key]: Number(e.target.value) })} />
              </div>
            ))}
            <div className="flex items-center gap-2"><span className="text-xs text-slate-600">Horizon</span><Input type="number" className="h-8 w-20 font-mono" value={horizon} data-testid="sim-horizon-input" onChange={(e) => setHorizon(Number(e.target.value))} /><span className="text-xs text-slate-500">days</span></div>
            <Button className="w-full" data-testid="sim-run-btn" disabled={run.isPending} onClick={() => run.mutate()}>{run.isPending ? "Simulating…" : "Run simulation"}</Button>
          </div>
        </Panel>
        <div className="space-y-5 xl:col-span-8">
          {sim ? <>
            <div className="grid grid-cols-2 gap-4 md:grid-cols-4">
              <StatCard testId="sim-delta-revenue" label="Revenue vs baseline" value={fmtDelta(sim.deltas_pct.revenue)} hint={fmtMoney(sim.scenario_totals.revenue)} accent={sim.deltas_pct.revenue >= 0 ? "emerald" : "rose"} />
              <StatCard testId="sim-delta-orders" label="Orders vs baseline" value={fmtDelta(sim.deltas_pct.orders)} hint={fmtNum(sim.scenario_totals.orders)} />
              <StatCard testId="sim-delta-cancellations" label="Cancellations" value={fmtDelta(sim.deltas_pct.cancellations)} hint={fmtNum(sim.scenario_totals.cancellations)} accent="amber" />
              <StatCard testId="sim-delta-margin" label="Gross margin" value={fmtMoney(sim.scenario_totals.gross_margin)} hint={`margin ${(sim.margin_ratio * 100).toFixed(1)}%`} accent="rose" />
            </div>
            <Panel title="Baseline vs scenario revenue" subtitle={`${sim.name} · ${sim.horizon_days}d · ${fmtTime(sim.created_at)}`} testId="sim-chart-panel">
              <div className="h-64"><ResponsiveContainer width="100%" height="100%"><LineChart data={chart}>
                <CartesianGrid stroke={CHART.grid} vertical={false} /><XAxis dataKey="date" stroke={CHART.axis} fontSize={10} /><YAxis stroke={CHART.axis} fontSize={10} tickFormatter={(v: number) => fmtMoney(v)} width={60} />
                <Tooltip contentStyle={tooltipStyle} formatter={(v: number) => fmtMoney(v, false)} /><Legend />
                <Line dataKey="baseline" stroke={CHART.axis} strokeDasharray="4 3" dot={false} /><Line dataKey="scenario" stroke={CHART.cyan} strokeWidth={2} dot={false} />
              </LineChart></ResponsiveContainer></div>
            </Panel>
            <div className="grid gap-5 md:grid-cols-2">
              <Panel title="Driver contributions" testId="sim-drivers-panel">{sim.drivers.map((d) => <div key={d.name} className="flex justify-between border-b border-slate-100 py-1.5 text-xs"><span className="text-slate-700">{d.name}<span className="ml-1 text-slate-500">{d.detail}</span></span><span className={`font-mono ${d.contribution_pct >= 0 ? "text-emerald-700" : "text-rose-700"}`}>{fmtDelta(d.contribution_pct)}</span></div>)}</Panel>
              <Panel title="Model card" subtitle="What is fitted vs assumed" testId="sim-model-card">
                <p className="font-mono text-[11px] text-slate-700">elasticity {sim.model_card.elasticity} · {sim.model_card.elasticity_fitted_from_data ? "fitted" : "assumed"}</p>
                <p className="font-mono text-[11px] text-slate-700">delay→cancel {sim.model_card.delay_cancel_sensitivity} · {sim.model_card.delay_response_fitted_from_data ? "fitted" : "assumed"}</p>
                <p className="font-mono text-[11px] text-slate-500">baseline window {sim.model_card.baseline_window_days} days</p>
                <ul className="mt-2 list-disc space-y-1 pl-4 text-[11px] text-amber-800">{sim.model_card.assumptions.map((a) => <li key={a}>{a}</li>)}</ul>
              </Panel>
            </div>
          </> : <Empty text="Set the levers and run a simulation." testId="sim-empty" />}
        </div>
      </div>
    </div>
  );
}
