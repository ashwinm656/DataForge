import { useEffect, useState, type ReactNode } from "react";
import { useNavigate } from "react-router-dom";
import { ClerkProvider, useAuth } from "@clerk/react";
import { setTokenGetter } from "@/lib/api";

// Brand Clerk once: styles sign-in, sign-up and the user menu in the light indigo theme.
const appearance = {
  variables: {
    colorPrimary: "#4F46E5",
    colorPrimaryForeground: "#FFFFFF",
    colorBackground: "#FFFFFF",
    colorForeground: "#0F172A",
    colorInput: "#F8FAFC",
    colorInputForeground: "#0F172A",
    colorBorder: "#CBD5E1",
    fontFamily: "'Plus Jakarta Sans Variable', sans-serif",
    borderRadius: "0.625rem",
  },
};

interface ClerkConfig { enabled: boolean; publishable_key: string; proxy_url: string }

// Registers Clerk's getToken with the fetch layer so every /api call carries the session.
function TokenBridge() {
  const { getToken, isSignedIn } = useAuth();
  useEffect(() => {
    setTokenGetter(isSignedIn ? () => getToken() : null);
    return () => setTokenGetter(null);
  }, [getToken, isSignedIn]);
  return null;
}

// Starts Clerk from the backend's runtime config, so deploy's live keys need no rebuild.
// Must render inside <BrowserRouter> so Clerk navigates without reloading.
export default function ClerkAuthProvider({ children }: { children: ReactNode }) {
  const navigate = useNavigate();
  const [config, setConfig] = useState<ClerkConfig | null>(null);
  const [unavailable, setUnavailable] = useState(false);

  // Retries while the backend restarts: Clerk components crash without <ClerkProvider>.
  useEffect(() => {
    let cancelled = false;
    const load = async (attempt = 0): Promise<void> => {
      try {
        const cfg = (await (await fetch("/api/clerk/config")).json()) as ClerkConfig;
        if (cfg.enabled) {
          if (!cancelled) setConfig(cfg);
          return;
        }
      } catch {
        /* backend restarting — retry */
      }
      if (cancelled) return;
      if (attempt >= 20) {
        setUnavailable(true);
        return;
      }
      setTimeout(() => void load(attempt + 1), 1500);
    };
    void load();
    return () => {
      cancelled = true;
    };
  }, []);

  if (unavailable)
    return <p data-testid="auth-unavailable" style={{ padding: 24 }}>Sign-in is unavailable right now. Refresh the page to try again.</p>;
  if (!config)
    return (
      <div className="flex min-h-svh items-center justify-center " data-testid="auth-loading">
        <span className="font-mono text-xs uppercase tracking-[0.2em] text-slate-500">Initializing DATAFORGE…</span>
      </div>
    );
  return (
    <ClerkProvider
      publishableKey={config.publishable_key}
      proxyUrl={config.proxy_url || undefined}
      appearance={appearance}
      routerPush={(to: string) => navigate(to)}
      routerReplace={(to: string) => navigate(to, { replace: true })}
      signInUrl="/sign-in"
      signUpUrl="/sign-up"
      signInFallbackRedirectUrl="/"
      signUpFallbackRedirectUrl="/"
      afterSignOutUrl="/sign-in"
    >
      <TokenBridge />
      {children}
    </ClerkProvider>
  );
}
