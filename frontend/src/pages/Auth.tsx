import { SignIn, SignUp } from "@clerk/react";

function AuthLayout({ children }: { children: React.ReactNode }) {
  return (
    <div className="grid min-h-svh lg:grid-cols-[1.1fr_1fr]">
      <div className="relative hidden overflow-hidden p-12 text-white lg:flex lg:flex-col lg:justify-between"
        style={{ background: "radial-gradient(700px 400px at 90% 10%, rgba(56,189,248,0.35), transparent 60%), linear-gradient(140deg, #312E81 0%, #4338CA 45%, #4F46E5 70%, #0EA5E9 120%)" }}>
        <div className="pointer-events-none absolute inset-0 opacity-[0.12]" style={{ backgroundImage: "linear-gradient(rgba(255,255,255,.5) 1px, transparent 1px), linear-gradient(90deg, rgba(255,255,255,.5) 1px, transparent 1px)", backgroundSize: "44px 44px" }} />
        <div className="relative flex items-center gap-3">
          <div className="grid size-10 place-items-center rounded-xl bg-white/15 font-heading font-extrabold ring-1 ring-white/30 backdrop-blur">DF</div>
          <span className="font-heading text-lg font-extrabold tracking-tight">DATAFORGE</span>
        </div>
        <div className="relative max-w-lg">
          <p className="text-xs font-semibold uppercase tracking-[0.12em] text-indigo-100">Enterprise Data Simulation & Intelligence System</p>
          <h1 className="mt-4 text-[44px] font-extrabold leading-[1.06]">An enterprise that generates, processes and explains its own data.</h1>
          <p className="mt-5 text-[15px] leading-relaxed text-indigo-100/90">Synthetic data factory → event stream → Bronze / Silver / Gold pipelines → digital twin, what-if simulation, explainable AI, knowledge graph, self-evolving ML and approval-gated DataOps agents.</p>
        </div>
        <div className="relative">
          <div className="grid grid-cols-3 gap-3 text-xs">
            {["Factory", "Medallion", "Intelligence"].map((t, i) => (
              <div key={t} className="rounded-xl bg-white/10 p-3 ring-1 ring-white/20 backdrop-blur"><span className="font-bold text-sky-200">0{i + 1}</span> <span className="font-medium">{t}</span></div>
            ))}
          </div>
          <p className="mt-6 text-sm text-indigo-100" data-testid="auth-credit">
            Designed and built by <a href="https://github.com/ashwinm656" target="_blank" rel="noreferrer" className="font-semibold text-white underline-offset-4 hover:underline">Ashwin Muralidharan</a>
          </p>
        </div>
      </div>
      <div className="flex flex-col items-center justify-center gap-6 p-6">
        {children}
        <p className="text-xs text-slate-400 lg:hidden">Built by <span className="font-semibold text-slate-600">Ashwin Muralidharan</span></p>
      </div>
    </div>
  );
}

export function SignInPage() {
  return <AuthLayout><div data-testid="sign-in-page"><SignIn routing="path" path="/sign-in" signUpUrl="/sign-up" withSignUp /></div></AuthLayout>;
}

export function SignUpPage() {
  return <AuthLayout><div data-testid="sign-up-page"><SignUp routing="path" path="/sign-up" signInUrl="/sign-in" /></div></AuthLayout>;
}