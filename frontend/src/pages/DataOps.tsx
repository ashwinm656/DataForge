import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Bot, Check, X } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Textarea } from "@/components/ui/textarea";
import { Checkbox } from "@/components/ui/checkbox";
import { apiGet, apiPost, errorMessage } from "@/lib/api";
import type { Agent, AgentAction, AgentRun } from "@/lib/types";
import { Empty, PageHeader, Panel, StatusBadge, fmtTime } from "@/components/df/kit";

export default function DataOps() {
  const qc = useQueryClient();
  const [useLlm, setUseLlm] = useState(false);
  const [notes, setNotes] = useState<Record<string, string>>({});
  const agents = useQuery({ queryKey: ["agents"], queryFn: () => apiGet<Agent[]>("/dataops/agents"), refetchInterval: 10000 });
  const actions = useQuery({ queryKey: ["actions"], queryFn: () => apiGet<AgentAction[]>("/dataops/actions?limit=40"), refetchInterval: 10000 });
  const runs = useQuery({ queryKey: ["agent-runs"], queryFn: () => apiGet<AgentRun[]>("/dataops/runs?limit=12"), refetchInterval: 10000 });
  const inv = () => ["agents", "actions", "agent-runs"].forEach((k) => void qc.invalidateQueries({ queryKey: [k] }));
  const run = useMutation({ mutationFn: (id: string) => apiPost<AgentRun>(`/dataops/agents/${id}/run`, { use_llm: useLlm }),
    onSuccess: (r) => { toast.success(r.summary.slice(0, 140)); inv(); }, onError: (e) => toast.error(errorMessage(e)) });
  const decide = useMutation({ mutationFn: (v: { id: string; approved: boolean }) => apiPost<AgentAction>(`/dataops/actions/${v.id}/decide`, { approved: v.approved, note: notes[v.id] ?? "" }),
    onSuccess: (a) => { toast.success(`Action ${a.status}${a.result ? `: ${a.result.slice(0, 90)}` : ""}`); inv(); void qc.invalidateQueries({ queryKey: ["actions", "pending_approval"] }); }, onError: (e) => toast.error(errorMessage(e)) });
  const pending = actions.data?.filter((a) => a.status === "pending_approval") ?? [];
  const history = actions.data?.filter((a) => a.status !== "pending_approval") ?? [];

  return (
    <div>
      <PageHeader eyebrow="Autonomous DataOps Agents" title="Agents operate — humans approve"
        description="Four agents run on a schedule against real platform state. Low-impact actions auto-execute; high-impact ones (dataset quarantine, incident resolution, recovery playbooks, retraining) wait for operator approval with an audit note."
        actions={<label className="flex items-center gap-2 text-xs text-slate-600"><Checkbox checked={useLlm} onCheckedChange={(c: boolean) => setUseLlm(c)} data-testid="dataops-llm-checkbox" />AI-written run summaries</label>} />
      <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-4">
        {agents.data?.map((a) => (
          <div key={a.id} className="rounded-lg border border-slate-200 bg-white p-4" data-testid={`agent-card-${a.id}`}>
            <div className="flex items-center justify-between"><span className="flex items-center gap-2 text-sm text-slate-900"><Bot className="size-4 text-emerald-600" />{a.name}</span><StatusBadge status={a.status} /></div>
            <p className="mt-1 text-xs text-slate-500">{a.focus}</p>
            <p className="mt-2 font-mono text-[10px] text-slate-500">{a.runs} runs · every {a.interval_seconds}s · last {fmtTime(a.last_run_at)}</p>
            <Button size="sm" variant="outline" className="mt-3 w-full" data-testid={`agent-run-btn-${a.id}`} disabled={run.isPending} onClick={() => run.mutate(a.id)}>Run now</Button>
          </div>))}
      </div>
      <div className="mt-5 grid grid-cols-1 gap-5 xl:grid-cols-12">
        <Panel className="xl:col-span-7" title={`Approval queue · ${pending.length}`} subtitle="High-impact actions held for a human decision" testId="approval-queue-panel">
          <div className="space-y-3">{pending.map((a) => (
            <div key={a.id} className="rounded-lg border border-slate-300 bg-gradient-to-r from-amber-50/70 via-white to-indigo-50/60 p-3" data-testid="approval-card">
              <div className="flex items-center justify-between gap-2"><span className="text-sm text-slate-900">{a.title}</span><StatusBadge status={a.impact} /></div>
              <p className="mt-1 text-xs text-slate-600">{a.detail}</p>
              <p className="mt-1 font-mono text-[10px] text-slate-500">{a.agent_id} · {a.kind} · {JSON.stringify(a.params).slice(0, 90)} · {fmtTime(a.proposed_at)}</p>
              <Textarea className="mt-2 min-h-12 text-xs" placeholder="Audit note (recorded with the decision)" value={notes[a.id] ?? ""} data-testid="approval-note-input" onChange={(e) => setNotes({ ...notes, [a.id]: e.target.value })} />
              <div className="mt-2 flex gap-2">
                <Button size="sm" className="bg-gradient-to-r from-emerald-600 to-teal-500 text-white hover:from-emerald-700 hover:to-teal-600" data-testid="approval-approve-btn" disabled={decide.isPending} onClick={() => decide.mutate({ id: a.id, approved: true })}><Check className="mr-1 size-3.5" />Approve</Button>
                <Button size="sm" variant="destructive" data-testid="approval-reject-btn" disabled={decide.isPending} onClick={() => decide.mutate({ id: a.id, approved: false })}><X className="mr-1 size-3.5" />Reject</Button>
              </div>
            </div>))}
            {!pending.length && <Empty text="No actions awaiting approval." testId="approval-empty" />}
          </div>
        </Panel>
        <Panel className="xl:col-span-5" title="Agent run log" testId="agent-runs-panel">
          <div className="max-h-[460px] space-y-2 overflow-y-auto">{runs.data?.map((r) => (
            <div key={r.id} className="border-b border-slate-100 pb-2" data-testid="agent-run-item">
              <p className="font-mono text-[10px] text-slate-500">{r.agent_id} · {fmtTime(r.at)} · {r.duration_ms}ms {r.llm_used && "· AI summary"}</p>
              <p className="text-xs text-slate-700">{r.summary}</p>
            </div>))}</div>
        </Panel>
      </div>
      <Panel className="mt-5" title="Action history" testId="action-history-panel">
        {history.slice(0, 15).map((a) => <div key={a.id} className="flex flex-wrap items-center gap-2 border-b border-slate-100 py-1.5 text-xs" data-testid="action-history-row"><StatusBadge status={a.status} /><span className="text-slate-700">{a.title}</span><span className="truncate font-mono text-[10px] text-slate-500">{a.result}</span></div>)}
      </Panel>
    </div>
  );
}
