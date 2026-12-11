import type { ReactNode } from "react";
import { cn } from "@/lib/utils";
import { AlertTriangle, CheckCircle2, Clock, Info, XCircle } from "lucide-react";

export const fmtMoney = (v: number | null | undefined, compact = true) =>
  v == null ? "—" : new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", notation: compact ? "compact" : "standard", maximumFractionDigits: compact ? 1 : 0 }).format(v);
export const fmtNum = (v: number | null | undefined) =>
  v == null ? "—" : new Intl.NumberFormat("en-US", { notation: v > 99999 ? "compact" : "standard", maximumFractionDigits: 1 }).format(v);
export const fmtPct = (v: number | null | undefined, digits = 1) => (v == null ? "—" : `${(v * 100).toFixed(digits)}%`);
export const fmtDelta = (v: number | null | undefined) => (v == null ? "—" : `${v > 0 ? "+" : ""}${v.toFixed(1)}%`);
export const fmtTime = (v: string | null | undefined) => (v ? new Date(v).toLocaleString(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" }) : "—");

// Light-surface chart palette (keys kept stable for every page).
export const CHART = { blue: "#4F46E5", cyan: "#0EA5E9", green: "#10B981", amber: "#F59E0B", rose: "#EC4899", indigo: "#8B5CF6", grid: "#E2E8F0", axis: "#64748B" };
export const tooltipStyle = { background: "#FFFFFF", border: "1px solid #CBD5E1", borderRadius: 10, fontSize: 12, color: "#0F172A", boxShadow: "0 8px 20px -6px rgba(15,23,42,0.15)" };

export function PageHeader({ eyebrow, title, description, actions }: { eyebrow: string; title: string; description: string; actions?: ReactNode }) {
  return (
    <div className="mb-7 flex flex-col gap-4 lg:flex-row lg:items-end lg:justify-between animate-forge-rise">
      <div className="max-w-3xl">
        <p className="inline-flex items-center gap-2 rounded-full border border-indigo-200/70 bg-white/70 px-2.5 py-0.5 text-[11px] font-semibold uppercase tracking-[0.08em] text-indigo-700 backdrop-blur">
          <span className="size-1.5 rounded-full bg-gradient-to-br from-indigo-500 to-sky-400" />{eyebrow}
        </p>
        <h1 className="mt-3 text-3xl font-bold text-slate-900 lg:text-[34px]" data-testid="page-title">{title}</h1>
        <p className="mt-2 text-[15px] leading-relaxed text-slate-600">{description}</p>
      </div>
      {actions && <div className="flex shrink-0 flex-wrap items-center gap-2">{actions}</div>}
    </div>
  );
}

export function Panel({ title, subtitle, actions, children, className, testId }: { title?: string; subtitle?: string; actions?: ReactNode; children: ReactNode; className?: string; testId?: string }) {
  return (
    <section data-testid={testId} className={cn("df-card animate-forge-rise hover:shadow-[var(--shadow-card-hover)]", className)}>
      {(title || actions) && (
        <header className="flex items-start justify-between gap-3 border-b border-slate-100 px-5 py-3.5">
          <div>
            {title && <h3 className="text-[15px] font-bold text-slate-900">{title}</h3>}
            {subtitle && <p className="mt-0.5 text-xs text-slate-500">{subtitle}</p>}
          </div>
          {actions}
        </header>
      )}
      <div className="p-5">{children}</div>
    </section>
  );
}

const ACCENT = {
  sky: { bar: "from-indigo-500 to-sky-400", glow: "from-indigo-500/10" },
  emerald: { bar: "from-emerald-500 to-teal-300", glow: "from-emerald-500/10" },
  amber: { bar: "from-amber-500 to-yellow-300", glow: "from-amber-500/10" },
  rose: { bar: "from-rose-500 to-pink-300", glow: "from-rose-500/10" },
};

export function StatCard({ label, value, delta, hint, testId, accent = "sky" }: { label: string; value: string; delta?: number | null; hint?: string; testId: string; accent?: keyof typeof ACCENT }) {
  const a = ACCENT[accent];
  return (
    <div data-testid={testId} className="df-card group relative overflow-hidden p-5 hover:-translate-y-0.5 hover:shadow-[var(--shadow-card-hover)]">
      <span className={cn("absolute inset-x-0 top-0 h-[3px] bg-gradient-to-r", a.bar)} />
      <span className={cn("pointer-events-none absolute -right-10 -top-10 size-32 rounded-full bg-gradient-to-br to-transparent blur-2xl", a.glow)} />
      <p className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">{label}</p>
      <p className="mt-2 font-heading text-[26px] font-bold tracking-tight text-slate-900" data-testid={`${testId}-value`}>{value}</p>
      <div className="mt-1.5 flex items-center gap-2 text-xs">
        {delta != null && (
          <span className={cn("rounded-full px-1.5 py-0.5 font-semibold", delta >= 0 ? "bg-emerald-50 text-emerald-700" : "bg-rose-50 text-rose-700")}>{fmtDelta(delta)}</span>
        )}
        {hint && <span className="text-slate-500">{hint}</span>}
      </div>
    </div>
  );
}

const STATUS_STYLE: Record<string, { cls: string; icon: typeof Info }> = {
  ok: { cls: "border-emerald-200 bg-emerald-50 text-emerald-700", icon: CheckCircle2 },
  warn: { cls: "border-amber-200 bg-amber-50 text-amber-700", icon: AlertTriangle },
  bad: { cls: "border-rose-200 bg-rose-50 text-rose-700", icon: XCircle },
  pending: { cls: "border-indigo-200 bg-indigo-50 text-indigo-700", icon: Clock },
  info: { cls: "border-slate-200 bg-slate-50 text-slate-600", icon: Info },
};
const STATUS_MAP: Record<string, keyof typeof STATUS_STYLE> = {
  completed: "ok", healthy: "ok", executed: "ok", resolved: "ok", recovered: "ok", succeeded: "ok", delivered: "ok", investigated: "ok", noop: "info",
  running: "pending", queued: "pending", pending_approval: "pending", investigating: "pending", in_transit: "pending", shipped: "pending", placed: "pending", paid: "pending",
  watch: "warn", medium: "warn", attention: "warn", warning: "warn", high: "bad", returned: "warn",
  failed: "bad", critical: "bad", drifted: "bad", rejected: "bad", open: "warn", cancelled: "bad", injected: "bad", degraded: "bad",
  low: "info", info: "info", superseded: "info",
  resolved_with_dead_letters: "warn", recovery_pending: "pending", recovery_failed: "bad", pending_retry: "pending", dead_letter: "bad",
};

export function StatusBadge({ status, testId }: { status: string; testId?: string }) {
  const s = STATUS_STYLE[STATUS_MAP[status] ?? "info"];
  const Icon = s.icon;
  return (
    <span data-testid={testId} className={cn("inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-[10.5px] font-semibold uppercase tracking-wide", s.cls)}>
      <Icon className="size-3" aria-hidden />
      {status.replace(/_/g, " ")}
    </span>
  );
}

export function TierPill({ layer }: { layer: string }) {
  const cls = layer === "bronze" ? "bg-gradient-to-r from-orange-100 to-amber-50 text-orange-800 border-orange-200"
    : layer === "silver" ? "bg-gradient-to-r from-slate-200 to-slate-50 text-slate-700 border-slate-300"
    : layer === "gold" ? "bg-gradient-to-r from-amber-200 to-yellow-50 text-amber-800 border-amber-300"
    : "bg-slate-100 text-slate-700 border-slate-200";
  return <span className={cn("rounded-full border px-2.5 py-0.5 text-[10.5px] font-bold uppercase tracking-wide", cls)}>{layer}</span>;
}

export function Empty({ text, testId }: { text: string; testId?: string }) {
  return <p data-testid={testId} className="rounded-lg border border-dashed border-slate-300 bg-slate-50/70 px-4 py-6 text-center text-xs text-slate-500">{text}</p>;
}

export function LiveDot() {
  return <span className="inline-block size-2 rounded-full bg-emerald-500 animate-forge-pulse" aria-hidden />;
}

export const thCls = "px-3 py-2.5 text-left text-[11px] font-semibold uppercase tracking-wide text-slate-500 bg-slate-50 border-b border-slate-200";
export const tdCls = "px-3 py-2.5 text-[13px] text-slate-700 border-b border-slate-100";
