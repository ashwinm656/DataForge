import { useQuery } from "@tanstack/react-query";
import { Bar, BarChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "@/lib/recharts";
import { apiGet } from "@/lib/api";
import type { CustomerAnalytics, ExecAnalytics, SupplyChain } from "@/lib/types";
import { CHART, PageHeader, Panel, StatCard, fmtMoney, fmtNum, fmtPct, tdCls, thCls, tooltipStyle } from "@/components/df/kit";

export default function Kpis() {
  const ex = useQuery({ queryKey: ["exec"], queryFn: () => apiGet<ExecAnalytics>("/analytics/exec") });
  const sc = useQuery({ queryKey: ["supply"], queryFn: () => apiGet<SupplyChain>("/analytics/supply-chain") });
  const cu = useQuery({ queryKey: ["customers"], queryFn: () => apiGet<CustomerAnalytics>("/analytics/customers") });
  const k = ex.data?.kpis;
  const series = (ex.data?.series ?? []).slice(-90);
  const cats = Object.entries(ex.data?.category_revenue ?? {}).map(([category, revenue]) => ({ category, revenue })).sort((a, b) => b.revenue - a.revenue);

  return (
    <div>
      <PageHeader eyebrow="Enterprise analytics · Gold layer" title="Executive, supply-chain & customer analytics"
        description="Every number is aggregated from Gold marts computed by the pipelines over generated data — no hardcoded metrics." />
      <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-4">
        <StatCard testId="kpi-metric-total-revenue" label="Revenue · last 7d" value={fmtMoney(k?.last7.revenue)} delta={k?.delta_revenue_vs_prior7_pct} />
        <StatCard testId="kpi-metric-cancellation" label="Cancellation rate" value={fmtPct(k?.last7.cancellation_rate)} hint={`returns ${fmtPct(k?.last7.return_rate)}`} accent="rose" />
        <StatCard testId="kpi-metric-inventory" label="Inventory value" value={fmtMoney(sc.data?.summary.inventory_value)} hint={`${k?.low_stock_count ?? 0} low-stock SKUs`} accent="amber" />
        <StatCard testId="kpi-metric-customers" label="Customers" value={fmtNum(cu.data?.total_customers)} hint={`${fmtNum(ex.data?.generation_summary.events)} events generated`} accent="emerald" />
      </div>
      <div className="mt-5 grid grid-cols-1 gap-5 xl:grid-cols-12">
        <Panel className="xl:col-span-8" title="Daily revenue & orders" subtitle="Last 90 days, gold_daily_metrics" testId="revenue-series-panel">
          <div className="h-64"><ResponsiveContainer width="100%" height="100%"><LineChart data={series}>
            <CartesianGrid stroke={CHART.grid} vertical={false} /><XAxis dataKey="date" stroke={CHART.axis} fontSize={10} minTickGap={30} />
            <YAxis yAxisId="r" stroke={CHART.axis} fontSize={10} tickFormatter={(v: number) => fmtMoney(v)} width={60} /><YAxis yAxisId="o" orientation="right" stroke={CHART.axis} fontSize={10} width={40} />
            <Tooltip contentStyle={tooltipStyle} />
            <Line yAxisId="r" dataKey="revenue" stroke={CHART.blue} dot={false} strokeWidth={2} /><Line yAxisId="o" dataKey="orders_total" stroke={CHART.green} dot={false} strokeWidth={1.5} />
          </LineChart></ResponsiveContainer></div>
        </Panel>
        <Panel className="xl:col-span-4" title="Revenue by category" testId="category-revenue-panel">
          <div className="h-64"><ResponsiveContainer width="100%" height="100%"><BarChart data={cats} layout="vertical">
            <XAxis type="number" hide /><YAxis type="category" dataKey="category" stroke={CHART.axis} fontSize={10} width={92} />
            <Tooltip contentStyle={tooltipStyle} formatter={(v: number) => fmtMoney(v, false)} /><Bar dataKey="revenue" fill={CHART.cyan} radius={[0, 3, 3, 0]} />
          </BarChart></ResponsiveContainer></div>
        </Panel>
      </div>
      <div className="mt-5 grid grid-cols-1 gap-5 xl:grid-cols-2">
        <Panel title="Supplier scorecard" subtitle={`avg on-time ${fmtPct(sc.data?.summary.avg_on_time)} · worst first`} testId="supplier-scorecard-panel">
          <div className="max-h-80 overflow-auto"><table className="w-full"><thead><tr>{["Supplier", "Region", "Shipments", "On-time", "Transit d"].map((h) => <th key={h} className={thCls}>{h}</th>)}</tr></thead>
            <tbody>{sc.data?.scorecard.slice(0, 15).map((s) => <tr key={s.id} data-testid="supplier-row"><td className={tdCls}>{s.name}</td><td className={tdCls}>{s.region}</td><td className={tdCls}>{fmtNum(s.shipments)}</td><td className={tdCls}><span className={s.on_time_rate < 0.8 ? "text-rose-700" : "text-emerald-700"}>{fmtPct(s.on_time_rate)}</span></td><td className={tdCls}>{s.avg_transit_days}</td></tr>)}</tbody></table></div>
        </Panel>
        <Panel title="Customer segments & top accounts" testId="customer-segments-panel">
          <div className="mb-3 grid grid-cols-2 gap-2 md:grid-cols-4">{cu.data?.segments.map((s) => <div key={s._id} className="rounded border border-slate-200 bg-slate-50 p-2"><p className="font-mono text-[10px] uppercase text-slate-500">{s._id}</p><p className="font-mono text-sm text-slate-900">{fmtMoney(s.revenue)}</p><p className="text-[10px] text-slate-500">{s.customers} accts</p></div>)}</div>
          <div className="max-h-56 overflow-auto"><table className="w-full"><tbody>{cu.data?.top.slice(0, 12).map((c) => <tr key={c.customer_id}><td className={tdCls}>{c.name}</td><td className={tdCls}>{c.segment}</td><td className={tdCls}>{c.orders} ord</td><td className={tdCls}>{fmtMoney(c.revenue)}</td></tr>)}</tbody></table></div>
        </Panel>
      </div>
    </div>
  );
}
