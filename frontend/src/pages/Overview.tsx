import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Area, AreaChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "@/lib/recharts";
import { FileDown, RefreshCw } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { apiDownload, apiGet, apiPost, errorMessage } from "@/lib/api";
import type { TwinLive } from "@/lib/types";
import { CHART, Empty, LiveDot, PageHeader, Panel, StatCard, StatusBadge, fmtMoney, fmtNum, fmtPct, fmtTime, tdCls, thCls, tooltipStyle } from "@/components/df/kit";

export default function Overview() {
  const qc = useQueryClient();
  const live = useQuery({ queryKey: ["twin"], queryFn: () => apiGet<TwinLive>("/twin/live"), refetchInterval: 15000 });
  const report = useMutation({
    mutationFn: () => apiDownload("/reports/executive.pdf", "dataforge-executive-report.pdf"),
    onSuccess: () => toast.success("Executive report downloaded"),
    onError: (e) => toast.error(`Report failed: ${errorMessage(e)}`),
  });
  const tick = useMutation({
    mutationFn: () => apiPost<{ ticked: boolean; tick: number | null }>("/twin/tick"),
    onSuccess: (r) => { toast.success(r.ticked ? `Twin advanced to tick ${r.tick}` : "No data to tick yet"); void qc.invalidateQueries({ queryKey: ["twin"] }); },
    onError: (e) => toast.error(errorMessage(e)),
  });
  const k = live.data?.latest_tick?.kpis;
  const eh = live.data?.entity_health;
  const history = (live.data?.history ?? []).map((h) => ({ tick: h.tick, revenue: h.kpis.last7?.revenue ?? 0, orders: h.kpis.last7?.orders ?? 0 }));

  return (
    <div>
      <PageHeader eyebrow="Autonomous Enterprise Digital Twin" title="Live enterprise overview"
        description="A continuously evolving virtual enterprise built only from generated platform data. Each twin tick re-reads Gold metrics, records KPI moves and links business events to the entities they affect."
        actions={<><Button variant="outline" data-testid="executive-report-btn" onClick={() => report.mutate()} disabled={report.isPending}><FileDown className="mr-1.5 size-4" />{report.isPending ? "Preparing…" : "Executive report"}</Button><Button data-testid="twin-tick-btn" onClick={() => tick.mutate()} disabled={tick.isPending}><RefreshCw className="mr-1.5 size-4" />{tick.isPending ? "Ticking…" : "Advance twin"}</Button></>} />

      <div className="mb-3 flex items-center gap-2 font-mono text-[11px] text-slate-500" data-testid="twin-tick-info">
        <LiveDot /> tick #{live.data?.latest_tick?.tick ?? "—"} · {fmtTime(live.data?.latest_tick?.at)} · last 7 completed days to {k?.latest_date ?? "—"}
      </div>
      <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-4">
        <StatCard testId="kpi-revenue-7d" label="Revenue · 7d" value={fmtMoney(k?.last7.revenue)} delta={k?.delta_revenue_vs_prior7_pct} hint="vs prior 7d" />
        <StatCard testId="kpi-orders-7d" label="Orders · 7d" value={fmtNum(k?.last7.orders)} delta={k?.delta_orders_vs_prior7_pct} hint="vs prior 7d" accent="emerald" />
        <StatCard testId="kpi-aov-7d" label="Avg order value" value={fmtMoney(k?.last7.aov, false)} delta={k?.delta_aov_vs_prior7_pct} hint="vs prior 7d" accent="amber" />
        <StatCard testId="kpi-on-time-7d" label="On-time delivery" value={fmtPct(k?.last7.on_time_rate)} hint={`cancel ${fmtPct(k?.last7.cancellation_rate)}`} accent="rose" />
      </div>

      <div className="mt-5 grid grid-cols-1 gap-5 xl:grid-cols-12">
        <Panel className="xl:col-span-7" title="Twin KPI trajectory" subtitle="7-day rolling revenue recorded at each twin tick" testId="twin-history-panel">
          {history.length > 1 ? (
            <div className="h-56">
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={history}>
                  <defs><linearGradient id="tw" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stopColor={CHART.cyan} stopOpacity={0.35} /><stop offset="100%" stopColor={CHART.cyan} stopOpacity={0} /></linearGradient></defs>
                  <CartesianGrid stroke={CHART.grid} vertical={false} />
                  <XAxis dataKey="tick" stroke={CHART.axis} fontSize={11} />
                  <YAxis stroke={CHART.axis} fontSize={11} tickFormatter={(v: number) => fmtMoney(v)} width={64} />
                  <Tooltip contentStyle={tooltipStyle} formatter={(v: number) => fmtMoney(v, false)} />
                  <Area type="monotone" dataKey="revenue" stroke={CHART.cyan} fill="url(#tw)" strokeWidth={2} />
                </AreaChart>
              </ResponsiveContainer>
            </div>
          ) : <Empty text="The twin needs at least two ticks to draw a trajectory — it ticks every 15s." testId="twin-history-empty" />}
        </Panel>
        <Panel className="xl:col-span-5" title="Event → impact feed" subtitle="Business events and the KPIs / entities they moved" testId="twin-events-panel">
          <ul className="max-h-56 space-y-2 overflow-y-auto pr-1">
            {(live.data?.events ?? []).slice(0, 14).map((e) => (
              <li key={e.id} className="rounded border border-slate-200 bg-slate-50 px-3 py-2" data-testid="twin-event-item">
                <div className="flex items-center justify-between gap-2"><span className="text-xs font-medium text-slate-900">{e.title}</span><StatusBadge status={e.severity} /></div>
                <p className="mt-0.5 font-mono text-[11px] text-slate-500">{e.effect}</p>
              </li>
            ))}
            {!live.data?.events?.length && <Empty text="No twin events yet." />}
          </ul>
        </Panel>
      </div>

      <div className="mt-5 grid grid-cols-1 gap-5 lg:grid-cols-3">
        <Panel title="Inventory at risk" subtitle={`${k?.low_stock_count ?? 0} SKUs below reorder point`} testId="twin-low-stock-panel">
          {eh?.low_stock.length ? eh.low_stock.map((p) => (
            <div key={p.id} className="flex justify-between border-b border-slate-100 py-1.5 text-xs"><span className="truncate pr-2 text-slate-700">{p.name}</span><span className="font-mono text-amber-700">{p.stock_level}/{p.reorder_point}</span></div>
          )) : <Empty text="No stock risk." />}
        </Panel>
        <Panel title="Supplier risk" subtitle="On-time rate below 80%" testId="twin-supplier-risk-panel">
          {eh?.risky_suppliers.length ? eh.risky_suppliers.map((s) => (
            <div key={s.id} className="flex justify-between border-b border-slate-100 py-1.5 text-xs"><span className="truncate pr-2 text-slate-700">{s.name}</span><span className="font-mono text-rose-700">{fmtPct(s.on_time_rate)}</span></div>
          )) : <Empty text="All suppliers above 80% on-time." />}
        </Panel>
        <Panel title="Top customers" subtitle="Customer-360 revenue leaders" testId="twin-top-customers-panel">
          {eh?.top_customers.map((c) => (
            <div key={c.customer_id} className="flex justify-between border-b border-slate-100 py-1.5 text-xs"><span className="truncate pr-2 text-slate-700">{c.name} <span className="text-slate-500">· {c.segment}</span></span><span className="font-mono text-emerald-700">{fmtMoney(c.revenue)}</span></div>
          ))}
        </Panel>
      </div>

      <Panel className="mt-5" title="Latest transactions" subtitle="Most recent Silver-layer orders" testId="twin-recent-orders-panel">
        <div className="overflow-x-auto"><table className="w-full">
          <thead><tr><th className={thCls}>Order</th><th className={thCls}>Date</th><th className={thCls}>Region</th><th className={thCls}>Status</th><th className={thCls}>Total</th></tr></thead>
          <tbody>{eh?.recent_orders.map((o) => (
            <tr key={o.id} className="transition-colors hover:bg-indigo-50/70"><td className={tdCls}>{o.id.slice(0, 13)}…</td><td className={tdCls}>{fmtTime(o.order_date)}</td><td className={tdCls}>{o.region}</td><td className={tdCls}><StatusBadge status={o.status} /></td><td className={tdCls}>{fmtMoney(o.total_amount, false)}</td></tr>
          ))}</tbody>
        </table></div>
      </Panel>
    </div>
  );
}
