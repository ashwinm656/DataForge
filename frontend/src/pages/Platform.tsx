import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Textarea } from "@/components/ui/textarea";
import { apiGet, apiPost, errorMessage } from "@/lib/api";
import { Empty, PageHeader, Panel, StatusBadge, fmtNum, fmtTime, tdCls, thCls } from "@/components/df/kit";
import { cn } from "@/lib/utils";

// ---------------------------------------------------------------- API shapes (mirror backend routers)
type Row = Record<string, unknown>;
interface Component { ok: boolean; error?: string; [k: string]: unknown }
interface Stack { settings: Record<string, unknown>; components: Record<string, Component>; llm: { available: boolean; model: string } }
interface LakeTable { layer: string; table: string; rows: number; files: number; bytes: number; modified_at: string | null; columns: { name: string; type: string }[] }
interface QueryResult { columns: string[]; rows: Row[]; row_count: number; duration_ms: number; title?: string }
interface Report { name: string; title: string; sql: string }
interface HypTest { id: string; question: string; method: string; statistic: number | null; p_value: number | null; p_adjusted?: number | null; significant?: boolean; effect_size: Record<string, number | null>; n: number }
interface TestRun { at: string; tests: HypTest[]; n_orders: number; n_days: number }
interface AbResult { verdict: string; design: string; test: string; p_value: number | null; estimate: Record<string, number | null>; difference: number | null; difference_ci: (number | null)[]; relative_lift: number | null; achieved_power: number | null; n: Record<string, number>; srm?: { mismatch: boolean; p_value: number | null } }
interface Leader { name: string; metrics: Record<string, number>; mlflow_run_id?: string }
interface Experiment { id: string; task: string; at: string; champion: string; primary_metric: string; direction: string; champion_metric: number; baseline_metric: number; improvement_vs_baseline: number | null; promoted: boolean; leaderboard: Leader[]; feature_importance: { feature: string; importance: number }[]; mlflow: { model_name?: string; model_version?: string } }
interface Registry { tracking_uri: string; ui_url?: string | null; models: { task: string; model_name: string; champion_version: string | number | null; versions: { version: string; candidate?: string; created_at: string }[] }[] }
interface Monitor { task: string; at: string; status: string; mlflow_model: string; degradation?: number | null; worst_psi: number; live_rows: number; labelled_rows: number; live_metrics?: Record<string, number>; data_drift: { feature: string; ks_stat: number; ks_p: number; psi: number | null; time_trending: boolean }[] }
interface AiStep { id: string; tool: string; args: Row; thought?: string; ms: number; result: Row }
interface AiAnswer { id: string; question: string; mode: string; answer: string; steps: AiStep[]; citations: string[]; grounding: { grounded_ratio: number; ungrounded_numbers: string[]; numbers_checked: number } }

const TABS = [
  { id: "stack", label: "Technology stack" }, { id: "lake", label: "Lakehouse & SQL" },
  { id: "ds", label: "Data Science Studio" }, { id: "mlops", label: "MLOps & MLflow" }, { id: "ai", label: "AI Analyst" },
] as const;
type TabId = (typeof TABS)[number]["id"];

const fmtBytes = (b: number) => (b > 1e9 ? `${(b / 1e9).toFixed(2)} GB` : b > 1e6 ? `${(b / 1e6).toFixed(1)} MB` : `${(b / 1e3).toFixed(0)} KB`);
const fmtP = (p: number | null | undefined) => (p == null ? "—" : p < 1e-4 ? p.toExponential(1) : p.toFixed(4));
const cell = (v: unknown) => (v == null ? "—" : typeof v === "number" ? (Number.isInteger(v) ? fmtNum(v) : v.toFixed(4)) : typeof v === "object" ? JSON.stringify(v) : String(v));
const onErr = (e: unknown) => toast.error(errorMessage(e));

function DataTable({ columns, rows, testId }: { columns: string[]; rows: Row[]; testId?: string }) {
  if (!rows.length) return <Empty text="No rows." />;
  return (
    <div className="max-h-[420px] overflow-auto rounded-lg border border-slate-200" data-testid={testId}>
      <table className="w-full border-collapse">
        <thead className="sticky top-0"><tr>{columns.map((c) => <th key={c} className={thCls}>{c}</th>)}</tr></thead>
        <tbody>{rows.map((r, i) => <tr key={i}>{columns.map((c) => <td key={c} className={cn(tdCls, "font-mono text-[12px]")}>{cell(r[c])}</td>)}</tr>)}</tbody>
      </table>
    </div>
  );
}

// ---------------------------------------------------------------- stack
function StackTab() {
  const stack = useQuery({ queryKey: ["stack"], queryFn: () => apiGet<Stack>("/platform/stack"), refetchInterval: 20000 });
  if (!stack.data) return <Empty text={stack.isError ? errorMessage(stack.error) : "Checking components…"} />;
  const s = stack.data;
  return (
    <div className="grid grid-cols-1 gap-5 lg:grid-cols-3" data-testid="stack-tab">
      {Object.entries(s.components).map(([name, c]) => (
        <Panel key={name} title={name} actions={<StatusBadge status={c.ok ? "healthy" : "failed"} />} testId={`component-${name}`}>
          <dl className="space-y-1 font-mono text-[11px]">
            {Object.entries(c).filter(([k]) => k !== "ok").map(([k, v]) => (
              <div key={k} className="flex justify-between gap-3"><dt className="text-slate-500">{k}</dt><dd className="truncate text-right text-slate-800">{cell(v)}</dd></div>))}
          </dl>
        </Panel>))}
      <Panel title="AI" actions={<StatusBadge status={s.llm.available ? "healthy" : "idle"} />}>
        <p className="text-sm text-slate-600">{s.llm.available ? `LLM (${s.llm.model}) — tool-using analyst active` : "Built-in mode (no LLM key): rule-based narratives and the deterministic analyst planner."}</p>
      </Panel>
      <Panel title="Active configuration" className="lg:col-span-2">
        <dl className="grid grid-cols-1 gap-x-6 gap-y-1 font-mono text-[11px] md:grid-cols-2">
          {Object.entries(s.settings).map(([k, v]) => <div key={k} className="flex justify-between gap-3"><dt className="text-slate-500">{k}</dt><dd className="truncate text-slate-800">{cell(v)}</dd></div>)}
        </dl>
      </Panel>
    </div>
  );
}

// ---------------------------------------------------------------- lake + warehouse
function LakeTab() {
  const qc = useQueryClient();
  const tables = useQuery({ queryKey: ["lake"], queryFn: () => apiGet<LakeTable[]>("/lake/tables") });
  const reports = useQuery({ queryKey: ["wh-reports"], queryFn: () => apiGet<Report[]>("/warehouse/reports") });
  const [sql, setSql] = useState("SELECT region, COUNT(*) AS orders, ROUND(SUM(total_amount), 2) AS revenue\nFROM dw.fact_orders\nGROUP BY region ORDER BY revenue DESC");
  const [result, setResult] = useState<QueryResult | null>(null);
  const load = useMutation({ mutationFn: () => apiPost<{ rows: Record<string, number> }>("/warehouse/load"),
    onSuccess: (r) => toast.success(`Warehouse loaded: ${fmtNum(r.rows.fact_orders)} orders`), onError: onErr });
  const build = useMutation({ mutationFn: () => apiPost("/features/build"),
    onSuccess: () => { toast.success("Feature store rebuilt"); void qc.invalidateQueries({ queryKey: ["lake"] }); }, onError: onErr });
  const report = useMutation({ mutationFn: (name: string) => apiGet<QueryResult>(`/warehouse/reports/${name}`), onSuccess: setResult, onError: onErr });
  const query = useMutation({ mutationFn: () => apiPost<QueryResult>("/warehouse/query", { sql, limit: 200 }), onSuccess: setResult, onError: onErr });
  return (
    <div className="space-y-5" data-testid="lake-tab">
      <Panel title="Parquet lakehouse" subtitle="Bronze · Silver · Gold · Features · Quarantine (local folder or ADLS Gen2)"
        actions={<Button size="sm" variant="outline" disabled={build.isPending} onClick={() => build.mutate()} data-testid="build-features-btn">Rebuild features</Button>}>
        {tables.data?.length ? (
          <DataTable testId="lake-table" columns={["layer", "table", "rows", "files", "size", "columns", "modified"]}
            rows={tables.data.map((t) => ({ layer: t.layer, table: t.table, rows: t.rows, files: t.files, size: fmtBytes(t.bytes), columns: t.columns.length, modified: fmtTime(t.modified_at) }))} />
        ) : <Empty text="Lake is empty — run a pipeline." />}
      </Panel>
      <Panel title="SQL warehouse (PostgreSQL star schema)" subtitle="dim_date · dim_customer · dim_product · dim_supplier · fact_orders · fact_order_items · fact_shipments · fact_payments"
        actions={<Button size="sm" disabled={load.isPending} onClick={() => load.mutate()} data-testid="warehouse-load-btn">{load.isPending ? "Loading…" : "Load from lake"}</Button>}>
        <div className="mb-3 flex flex-wrap gap-2">
          {reports.data?.map((r) => <Button key={r.name} size="xs" variant="outline" title={r.title} onClick={() => report.mutate(r.name)}>{r.name.replace(/_/g, " ")}</Button>)}
        </div>
        <Textarea value={sql} onChange={(e) => setSql(e.target.value)} rows={5} className="font-mono text-xs" data-testid="sql-input" />
        <div className="mt-2 flex items-center gap-3">
          <Button size="sm" disabled={query.isPending} onClick={() => query.mutate()} data-testid="sql-run-btn">Run read-only query</Button>
          {result && <span className="font-mono text-[11px] text-slate-500">{result.title ?? "ad-hoc"} · {result.row_count} rows · {result.duration_ms} ms</span>}
        </div>
        {result && <div className="mt-3"><DataTable testId="sql-result" columns={result.columns} rows={result.rows} /></div>}
      </Panel>
    </div>
  );
}

// ---------------------------------------------------------------- data science
function DsTab() {
  const qc = useQueryClient();
  const latest = useQuery({ queryKey: ["ds-tests"], queryFn: () => apiGet<TestRun | Record<string, never>>("/ds/tests/latest") });
  const run = useMutation({ mutationFn: () => apiPost<TestRun>("/ds/tests"), onSuccess: () => void qc.invalidateQueries({ queryKey: ["ds-tests"] }), onError: onErr });
  const [ab, setAb] = useState({ metric: "conversion", split: "hash", group_a: "web", group_b: "mobile", experiment: "checkout-v2" });
  const [abRes, setAbRes] = useState<AbResult | null>(null);
  const runAb = useMutation({
    mutationFn: () => apiPost<AbResult>("/ds/ab", ab.split === "hash" ? { metric: ab.metric, split: "hash", experiment: ab.experiment } : { metric: ab.metric, split: ab.split, group_a: ab.group_a, group_b: ab.group_b }),
    onSuccess: setAbRes, onError: onErr });
  const tests = "tests" in (latest.data ?? {}) ? (latest.data as TestRun) : null;
  const sel = "h-8 rounded-md border border-slate-300 bg-white px-2 text-sm";
  return (
    <div className="space-y-5" data-testid="ds-tab">
      <Panel title="Hypothesis test battery" subtitle="SciPy + statsmodels on Silver/Gold · Benjamini–Hochberg FDR correction"
        actions={<Button size="sm" disabled={run.isPending} onClick={() => run.mutate()} data-testid="ds-run-tests">{run.isPending ? "Running…" : "Run tests"}</Button>}>
        {tests ? (
          <DataTable testId="ds-tests-table" columns={["question", "method", "n", "statistic", "p", "p (FDR)", "effect", "result"]}
            rows={tests.tests.map((t) => ({ question: t.question, method: t.method, n: t.n, statistic: t.statistic, p: fmtP(t.p_value), "p (FDR)": fmtP(t.p_adjusted),
              effect: Object.entries(t.effect_size).map(([k, v]) => `${k}=${v}`).join(" "), result: t.significant ? "significant" : "not significant" }))} />
        ) : <Empty text="No test run yet." />}
      </Panel>
      <Panel title="A/B testing" subtitle="Randomised (hash per customer, analysed per customer) or observational splits — z-test / Welch, CIs, power, SRM check">
        <div className="flex flex-wrap items-end gap-2">
          <label className="text-xs text-slate-500">Metric<br /><select className={sel} value={ab.metric} onChange={(e) => setAb({ ...ab, metric: e.target.value })}>
            <option value="conversion">conversion (not cancelled)</option><option value="order_value">order value</option><option value="units">units</option></select></label>
          <label className="text-xs text-slate-500">Split<br /><select className={sel} value={ab.split} onChange={(e) => setAb({ ...ab, split: e.target.value })}>
            <option value="hash">randomised (hash)</option><option value="channel">channel</option><option value="region">region</option><option value="segment">segment</option></select></label>
          {ab.split === "hash"
            ? <label className="text-xs text-slate-500">Experiment key<br /><input className={sel} value={ab.experiment} onChange={(e) => setAb({ ...ab, experiment: e.target.value })} /></label>
            : <>
              <label className="text-xs text-slate-500">A<br /><input className={sel} value={ab.group_a} onChange={(e) => setAb({ ...ab, group_a: e.target.value })} /></label>
              <label className="text-xs text-slate-500">B<br /><input className={sel} value={ab.group_b} onChange={(e) => setAb({ ...ab, group_b: e.target.value })} /></label>
            </>}
          <Button size="sm" disabled={runAb.isPending} onClick={() => runAb.mutate()} data-testid="ab-run">Analyse</Button>
        </div>
        {abRes && (
          <div className="mt-4 rounded-lg border border-slate-200 bg-slate-50 p-4 text-sm" data-testid="ab-result">
            <p className="font-semibold text-slate-900">{abRes.verdict}</p>
            <p className="mt-1 text-xs text-slate-500">{abRes.design} · {abRes.test}</p>
            <div className="mt-2 grid grid-cols-2 gap-2 font-mono text-[12px] md:grid-cols-4">
              <span>A: {cell(abRes.estimate.A)} (n={abRes.n.A})</span><span>B: {cell(abRes.estimate.B)} (n={abRes.n.B})</span>
              <span>Δ {cell(abRes.difference)} [{abRes.difference_ci.map(cell).join(", ")}]</span><span>p = {fmtP(abRes.p_value)} · power {cell(abRes.achieved_power)}</span>
              {abRes.srm && <span className={abRes.srm.mismatch ? "text-rose-600" : ""}>SRM p = {fmtP(abRes.srm.p_value)}</span>}
            </div>
          </div>)}
      </Panel>
    </div>
  );
}

// ---------------------------------------------------------------- MLOps
const ML_TASKS = [{ task: "cancellation", label: "Cancellation (classification)" }, { task: "order_value", label: "Order value (regression)" }, { task: "revenue_forecast", label: "Revenue (forecasting)" }];

function MlopsTab() {
  const qc = useQueryClient();
  const exps = useQuery({ queryKey: ["experiments"], queryFn: () => apiGet<Experiment[]>("/mlops/experiments?limit=12") });
  const reg = useQuery({ queryKey: ["registry"], queryFn: () => apiGet<Registry>("/mlops/registry") });
  const mons = useQuery({ queryKey: ["monitor"], queryFn: () => apiGet<Monitor[]>("/mlops/monitor?limit=6") });
  const inv = () => ["experiments", "registry", "monitor", "models"].forEach((k) => void qc.invalidateQueries({ queryKey: [k] }));
  const train = useMutation({ mutationFn: (task: string) => apiPost<Experiment>("/mlops/experiments", { task }),
    onSuccess: (e) => { toast.success(`${e.task}: champion ${e.champion}${e.promoted ? " (promoted)" : ""}`); inv(); }, onError: onErr });
  const monitor = useMutation({ mutationFn: (task: string) => apiPost<Monitor>("/mlops/monitor", { task }),
    onSuccess: (m) => { toast.success(`${m.task}: ${m.status}`); inv(); }, onError: onErr });
  return (
    <div className="space-y-5" data-testid="mlops-tab">
      <div className="grid grid-cols-1 gap-5 xl:grid-cols-3">
        {ML_TASKS.map((t) => {
          const e = exps.data?.find((x) => x.task === t.task);
          return (
            <Panel key={t.task} title={t.label} subtitle={e ? `last run ${fmtTime(e.at)} · ${e.mlflow.model_name ?? ""} v${e.mlflow.model_version ?? "?"}` : "no experiment yet"} testId={`mlops-${t.task}`}
              actions={e && <StatusBadge status={e.promoted ? "healthy" : "idle"} />}>
              {e ? (
                <>
                  <p className="mb-2 text-sm text-slate-700">Champion <b>{e.champion}</b> · {e.primary_metric} {e.champion_metric.toFixed(4)} vs baseline {e.baseline_metric.toFixed(4)}
                    {e.improvement_vs_baseline != null && <> ({(e.improvement_vs_baseline * 100).toFixed(1)}% better)</>}</p>
                  <DataTable columns={["candidate", e.primary_metric, "cv"]} rows={e.leaderboard.map((l) => ({ candidate: l.name, [e.primary_metric]: l.metrics[e.primary_metric], cv: l.metrics.cv_roc_auc_mean ?? l.metrics.cv_rmse_mean ?? l.metrics.smape_pct }))} />
                  {!!e.feature_importance.length && <p className="mt-2 font-mono text-[10px] text-slate-500">top features: {e.feature_importance.slice(0, 5).map((f) => f.feature).join(", ")}</p>}
                </>) : <Empty text="Compare candidates to create the first champion." />}
              <div className="mt-3 flex gap-2">
                <Button size="sm" disabled={train.isPending} onClick={() => train.mutate(t.task)} data-testid={`mlops-train-${t.task}`}>{train.isPending && train.variables === t.task ? "Training…" : "Run experiment"}</Button>
                {t.task !== "revenue_forecast" && <Button size="sm" variant="outline" disabled={monitor.isPending} onClick={() => monitor.mutate(t.task)}>Monitor</Button>}
              </div>
            </Panel>);
        })}
      </div>
      <Panel title="MLflow model registry" subtitle={reg.data ? `tracking: ${reg.data.tracking_uri}` : ""} actions={reg.data?.ui_url ? <a className="text-sm text-indigo-600 underline" href={reg.data.ui_url} target="_blank" rel="noreferrer">Open MLflow UI</a> : undefined}>
        {reg.data?.models.length ? <DataTable columns={["model", "champion", "versions"]} rows={reg.data.models.map((m) => ({ model: m.model_name, champion: m.champion_version ? `v${m.champion_version}` : "—", versions: m.versions.map((v) => `v${v.version} ${v.candidate ?? ""}`).join(" · ") }))} /> : <Empty text="No registered models yet." />}
      </Panel>
      <Panel title="Performance & drift monitoring" subtitle="Live metrics on settled orders after the training cutoff · KS + PSI per feature (time-trending features reported, not alarmed)">
        {mons.data?.length ? mons.data.map((m) => (
          <div key={m.at + m.task} className="flex flex-wrap items-center gap-3 border-b border-slate-100 py-2 font-mono text-[11px]">
            <StatusBadge status={m.status} /><span className="text-slate-800">{m.mlflow_model}</span>
            <span>degradation {m.degradation != null ? `${(m.degradation * 100).toFixed(1)}%` : "—"}</span><span>worst PSI {m.worst_psi}</span>
            <span>{m.labelled_rows} labelled / {m.live_rows} live rows</span><span className="ml-auto text-slate-500">{fmtTime(m.at)}</span>
          </div>)) : <Empty text="No monitoring runs yet." />}
      </Panel>
    </div>
  );
}

// ---------------------------------------------------------------- AI analyst
const EXAMPLES = ["Why did revenue move recently? Investigate the latest anomaly.", "How healthy are the pipelines and data quality?", "Which suppliers are hurting on-time delivery?", "How are the ML models doing — any drift?"];

function AiTab() {
  const [q, setQ] = useState(EXAMPLES[0]);
  const ask = useMutation({ mutationFn: (question: string) => apiPost<AiAnswer>("/ai/ask", { question }), onError: onErr });
  const a = ask.data;
  return (
    <div className="space-y-5" data-testid="ai-tab">
      <Panel title="Ask the analyst" subtitle="Tool-using agent: every claim cites a tool call over real platform data; numbers are checked against the observations">
        <Textarea value={q} onChange={(e) => setQ(e.target.value)} rows={3} data-testid="ai-question" />
        <div className="mt-2 flex flex-wrap gap-2">
          <Button size="sm" disabled={ask.isPending || q.trim().length < 3} onClick={() => ask.mutate(q)} data-testid="ai-ask">{ask.isPending ? "Investigating…" : "Ask"}</Button>
          {EXAMPLES.map((ex) => <Button key={ex} size="xs" variant="ghost" onClick={() => setQ(ex)}>{ex.slice(0, 38)}…</Button>)}
        </div>
      </Panel>
      {a && (
        <div className="grid grid-cols-1 gap-5 xl:grid-cols-5">
          <Panel className="xl:col-span-3" title="Answer" subtitle={`${a.mode === "llm" ? "LLM agent" : "deterministic analyst"} · grounded ${(a.grounding.grounded_ratio * 100).toFixed(0)}% of ${a.grounding.numbers_checked} numbers`} testId="ai-answer">
            <pre className="whitespace-pre-wrap font-sans text-sm leading-relaxed text-slate-800">{a.answer}</pre>
            {!!a.grounding.ungrounded_numbers.length && <p className="mt-2 text-xs text-rose-600">Not found in any observation: {a.grounding.ungrounded_numbers.join(", ")}</p>}
          </Panel>
          <Panel className="xl:col-span-2" title="Tool trace" subtitle="What the agent looked at">
            {a.steps.map((s) => (
              <details key={s.id} className="border-b border-slate-100 py-1.5">
                <summary className="cursor-pointer font-mono text-[11px] text-slate-700">[{s.id}] {s.tool}({JSON.stringify(s.args)}) · {s.ms} ms</summary>
                {s.thought && <p className="mt-1 text-[11px] italic text-slate-500">{s.thought}</p>}
                <pre className="mt-1 max-h-56 overflow-auto rounded bg-slate-50 p-2 font-mono text-[10px] text-slate-600">{JSON.stringify(s.result, null, 2)}</pre>
              </details>))}
          </Panel>
        </div>)}
    </div>
  );
}

export default function Platform() {
  const [tab, setTab] = useState<TabId>("stack");
  return (
    <div>
      <PageHeader eyebrow="Enterprise Data & AI Platform" title="Platform, Data Science, MLOps & AI"
        description="Kafka/Event Hubs streaming, pandas or Spark medallion engines, Parquet lakehouse, PostgreSQL warehouse, statistical inference and A/B testing, MLflow-tracked model comparison with drift monitoring, and a tool-using AI analyst grounded in platform data." />
      <div className="mb-5 flex flex-wrap gap-1 rounded-xl border border-slate-200 bg-white p-1" role="tablist">
        {TABS.map((t) => (
          <button key={t.id} role="tab" aria-selected={tab === t.id} data-testid={`platform-tab-${t.id}`} onClick={() => setTab(t.id)}
            className={cn("rounded-lg px-3 py-1.5 text-sm font-medium transition-colors", tab === t.id ? "bg-indigo-600 text-white" : "text-slate-600 hover:bg-slate-100")}>{t.label}</button>))}
      </div>
      {tab === "stack" && <StackTab />}
      {tab === "lake" && <LakeTab />}
      {tab === "ds" && <DsTab />}
      {tab === "mlops" && <MlopsTab />}
      {tab === "ai" && <AiTab />}
    </div>
  );
}
