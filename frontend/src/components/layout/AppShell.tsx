import { NavLink, Navigate, Outlet } from "react-router-dom";
import { Show, UserButton } from "@clerk/react";
import { useQuery } from "@tanstack/react-query";
import { Activity, BarChart3, Bot, Boxes, Cpu, FileCheck, FlaskConical, Layers, Share2, ShieldAlert, Sliders } from "lucide-react";
import { apiGet } from "@/lib/api";
import type { AgentAction, StreamStatus } from "@/lib/types";
import { cn } from "@/lib/utils";
import { LiveDot, fmtNum } from "@/components/df/kit";

const NAV = [
  { title: "Data Engines", items: [
    { name: "Overview & Live Twin", path: "/", icon: Activity, id: "overview" },
    { name: "Synthetic Factory", path: "/factory", icon: Cpu, id: "factory" },
    { name: "Medallion Pipelines", path: "/pipelines", icon: Layers, id: "pipelines" },
    { name: "Enterprise Analytics", path: "/kpis", icon: BarChart3, id: "kpis" },
  ] },
  { title: "Intelligence & AI", items: [
    { name: "What-If Simulator", path: "/simulator", icon: Sliders, id: "simulator" },
    { name: "XAI Investigations", path: "/xai", icon: ShieldAlert, id: "xai" },
    { name: "Knowledge Graph", path: "/knowledge-graph", icon: Share2, id: "knowledge-graph" },
    { name: "ML Laboratory", path: "/ml-lab", icon: FlaskConical, id: "ml-lab" },
    { name: "Platform · DS · MLOps · AI", path: "/platform", icon: Boxes, id: "platform" },
  ] },
  { title: "Operations & Control", items: [
    { name: "Autonomous DataOps", path: "/dataops", icon: Bot, id: "dataops" },
    { name: "Governance & Faults", path: "/governance", icon: FileCheck, id: "governance" },
  ] },
];

export const AUTHOR = "Ashwin Muralidharan";
export const AUTHOR_URL = "https://github.com/ashwinm656";

const Logo = ({ size = "size-9" }: { size?: string }) => (
  <div className={cn("grid place-items-center rounded-xl bg-gradient-to-br from-indigo-600 via-indigo-500 to-sky-400 font-heading text-sm font-extrabold text-white shadow-[0_6px_16px_-6px_rgba(79,70,229,0.6)]", size)}>DF</div>
);

function Shell() {
  const stream = useQuery({ queryKey: ["stream"], queryFn: () => apiGet<StreamStatus>("/pipelines/stream"), refetchInterval: 5000 });
  const pending = useQuery({ queryKey: ["actions", "pending_approval"], queryFn: () => apiGet<AgentAction[]>("/dataops/actions?status=pending_approval"), refetchInterval: 10000 });
  const pendingCount = pending.data?.length ?? 0;
  const lag = stream.data?.consumer_lag ?? 0;

  return (
    <div className="flex min-h-svh text-slate-700">
      <aside className="sticky top-0 hidden h-svh w-[260px] shrink-0 flex-col border-r border-slate-200 lg:flex" style={{ background: "var(--grad-sidebar)" }} data-testid="sidebar">
        <div className="flex items-center gap-3 px-5 py-5">
          <Logo />
          <div>
            <p className="font-heading text-[15px] font-extrabold tracking-tight text-slate-900">DATAFORGE</p>
            <p className="text-[10.5px] font-medium text-slate-500">Data Simulation & Intelligence</p>
          </div>
        </div>
        <nav className="flex-1 overflow-y-auto px-3 pb-4">
          {NAV.map((sec) => (
            <div key={sec.title} className="mt-5">
              <p className="px-3 pb-2 text-[10.5px] font-bold uppercase tracking-[0.1em] text-slate-400">{sec.title}</p>
              {sec.items.map((it) => (
                <NavLink key={it.path} to={it.path} end={it.path === "/"} data-testid={`nav-item-${it.id}`}
                  className={({ isActive }) => cn("group mb-0.5 flex items-center gap-3 rounded-lg px-3 py-2 text-[13.5px] font-medium transition-[background-color,color,box-shadow] duration-200",
                    isActive ? "bg-gradient-to-r from-indigo-600 to-indigo-500 text-white shadow-[0_6px_14px_-6px_rgba(79,70,229,0.55)]" : "text-slate-600 hover:bg-slate-100 hover:text-slate-900")}>
                  {({ isActive }) => (<>
                    <it.icon className={cn("size-4 shrink-0", isActive ? "text-white" : "text-slate-400 group-hover:text-indigo-600")} aria-hidden />
                    <span className="flex-1">{it.name}</span>
                    {it.id === "dataops" && pendingCount > 0 && (
                      <span className={cn("rounded-full px-1.5 text-[10.5px] font-bold", isActive ? "bg-white/25 text-white" : "bg-amber-100 text-amber-800")} data-testid="nav-pending-badge">{pendingCount}</span>
                    )}
                  </>)}
                </NavLink>
              ))}
            </div>
          ))}
        </nav>
        <div className="m-3 rounded-xl border border-indigo-100 bg-gradient-to-br from-indigo-50 via-white to-sky-50 p-3.5" data-testid="sidebar-stream-card">
          <div className="flex items-center gap-2 text-xs font-semibold text-slate-800"><LiveDot />Event stream</div>
          <p className="mt-1 text-[11.5px] text-slate-500">{fmtNum(stream.data?.events_total)} events · lag {fmtNum(lag)}</p>
        </div>
        <p className="px-5 pb-4 text-[11px] text-slate-400" data-testid="sidebar-credit">
          Built by <a href={AUTHOR_URL} target="_blank" rel="noreferrer" className="font-semibold text-slate-600 hover:text-indigo-600">{AUTHOR}</a>
        </p>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-30 flex items-center gap-4 border-b border-slate-200/80 bg-white/75 px-4 py-3 backdrop-blur-xl lg:px-8" data-testid="topbar">
          <div className="flex items-center gap-2 lg:hidden"><Logo size="size-8" /></div>
          <div className="flex items-center gap-2 rounded-full border border-emerald-200 bg-emerald-50 px-2.5 py-1 text-xs" data-testid="system-status">
            <LiveDot />
            <span className="font-semibold text-emerald-700">{lag > 0 ? "Streaming" : "All systems healthy"}</span>
          </div>
          <div className="hidden items-center gap-2 text-xs text-slate-500 md:flex">
            <span className="rounded-full bg-slate-100 px-2.5 py-1" data-testid="topbar-events-total">Events <b className="font-semibold text-slate-800">{fmtNum(stream.data?.events_total)}</b></span>
            <span className="rounded-full bg-slate-100 px-2.5 py-1" data-testid="topbar-consumer-lag">Lag <b className="font-semibold text-slate-800">{fmtNum(lag)}</b></span>
          </div>
          <div className="ml-auto flex items-center gap-3">
            {pendingCount > 0 && (
              <NavLink to="/dataops" data-testid="topbar-pending-approvals" className="rounded-full border border-amber-200 bg-gradient-to-r from-amber-50 to-orange-50 px-3 py-1 text-xs font-semibold text-amber-800 transition-shadow hover:shadow-sm">
                {pendingCount} pending approval{pendingCount > 1 ? "s" : ""}
              </NavLink>
            )}
            <div data-testid="user-menu"><UserButton /></div>
          </div>
        </header>
        <nav className="flex gap-1 overflow-x-auto border-b border-slate-200 bg-white/70 px-3 py-2 lg:hidden" data-testid="mobile-nav">
          {NAV.flatMap((s) => s.items).map((it) => (
            <NavLink key={it.path} to={it.path} end={it.path === "/"} data-testid={`mobile-nav-${it.id}`}
              className={({ isActive }) => cn("whitespace-nowrap rounded-full px-3 py-1.5 text-xs font-medium", isActive ? "bg-gradient-to-r from-indigo-600 to-indigo-500 text-white" : "text-slate-600 hover:bg-slate-100")}>{it.name}</NavLink>
          ))}
        </nav>
        <main className="flex-1 px-4 py-6 lg:px-8 lg:py-8"><Outlet /></main>
        <footer className="border-t border-slate-200 px-4 py-4 text-center text-xs text-slate-400 lg:px-8" data-testid="app-footer">
          DATAFORGE — designed and built by{" "}
          <a href={AUTHOR_URL} target="_blank" rel="noreferrer" className="font-semibold text-slate-600 hover:text-indigo-600">{AUTHOR}</a>
          {" "}· © {new Date().getFullYear()}
        </footer>
      </div>
    </div>
  );
}

export default function AppShell() {
  return (
    <>
      <Show when="signed-in"><Shell /></Show>
      <Show when="signed-out"><Navigate to="/sign-in" replace /></Show>
    </>
  );
}