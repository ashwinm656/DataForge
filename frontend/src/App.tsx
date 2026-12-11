import { Routes, Route } from "react-router-dom";
import { Toaster } from "@/components/ui/sonner";
import ClerkAuthProvider from "@/components/auth/ClerkAuthProvider";
import AppShell from "@/components/layout/AppShell";
import { SignInPage, SignUpPage } from "@/pages/Auth";
import Overview from "@/pages/Overview";
import Factory from "@/pages/Factory";
import Pipelines from "@/pages/Pipelines";
import Kpis from "@/pages/Kpis";
import Simulator from "@/pages/Simulator";
import Xai from "@/pages/Xai";
import KnowledgeGraph from "@/pages/KnowledgeGraph";
import MlLab from "@/pages/MlLab";
import DataOps from "@/pages/DataOps";
import Governance from "@/pages/Governance";
import Platform from "@/pages/Platform";

// One <Route> per page in src/pages; BrowserRouter already wraps this in main.tsx.
export default function App() {
  return (
    <ClerkAuthProvider>
      <Routes>
        <Route path="/sign-in/*" element={<SignInPage />} />
        <Route path="/sign-up/*" element={<SignUpPage />} />
        <Route element={<AppShell />}>
          <Route path="/" element={<Overview />} />
          <Route path="/factory" element={<Factory />} />
          <Route path="/pipelines" element={<Pipelines />} />
          <Route path="/kpis" element={<Kpis />} />
          <Route path="/simulator" element={<Simulator />} />
          <Route path="/xai" element={<Xai />} />
          <Route path="/knowledge-graph" element={<KnowledgeGraph />} />
          <Route path="/ml-lab" element={<MlLab />} />
          <Route path="/dataops" element={<DataOps />} />
          <Route path="/governance" element={<Governance />} />
          <Route path="/platform" element={<Platform />} />
          <Route path="*" element={<Overview />} />
        </Route>
      </Routes>
      <Toaster richColors position="bottom-right" />
    </ClerkAuthProvider>
  );
}
