// Hand-written mirrors of the backend response shapes (engine docs + routers).
// Keep in sync with backend/engine/* and backend/models/dataforge.py in the same edit.

export interface Scenario { key: string; label: string; description: string; parameters: Record<string, number> }
export interface FactoryConfig {
  scenario: string; seed: string; num_customers: number; num_products: number;
  num_suppliers: number; num_orders: number; window_days: number;
  schedule: { enabled: boolean; interval_minutes: number; orders_per_run: number; last_scheduled_at: string | null };
  continuous: { enabled: boolean; orders_per_minute: number };
}
export interface FactoryRun {
  id: string; kind: string; trigger: string; config: Partial<FactoryConfig>; seed: string | null;
  status: string; progress: { stage: string; events_done: number; events_total: number };
  stats: Record<string, number>; error: string | null; created_at: string;
  started_at: string | null; finished_at: string | null; duration_ms?: number; ingestion_path: string | null;
}
export interface FactoryStats { runs_total: number; runs_24h: number; records_generated: number; continuous_enabled: boolean }

export interface QualityCheck {
  dataset: string; rows: number; completeness: number; uniqueness: number;
  validity: number; referential_integrity: number; overall_score: number;
}
export interface PipelineRun {
  id: string; trigger: string; mode: string; status: string; started_at: string;
  finished_at?: string; duration_ms?: number; error: string | null;
  layers: {
    bronze?: { rows_landed: number; via_stream: number; by_topic: Record<string, number> };
    silver?: { rows_written: number; orders: number; quarantined: number; checks: QualityCheck[] };
    gold?: { dates_written: number; customers_360: number; suppliers_scored: number };
  };
  quality: { checks?: QualityCheck[]; overall_score?: number | null };
}
export interface Dataset { id: string; name: string; layer: string; entity: string; schema_fields: string[]; row_count: number; updated_at: string; status?: string }
export interface PipelineOverview { layer_rows: Record<string, number>; quarantined_total: number; latest_runs: PipelineRun[]; datasets: Dataset[] }
export interface StreamStatus {
  events_total: number; events_consumed: number; consumer_lag?: number; stream_retained: number;
  topics: { _id: string; count: number }[];
  recent: { _id: string; event_id: string; topic: string; type: string; entity_id: string; occurred_at: string }[];
}
export interface QuarantineRow { id: string; topic: string; reason: string; entity_id: string; at: string }

export interface KpiAgg {
  revenue: number; orders: number; completed: number; cancellation_rate: number;
  return_rate: number; aov: number; on_time_rate: number | null; active_customers: number;
}
export interface KpiSnapshot {
  today: KpiAgg; last7: KpiAgg; prior7: KpiAgg | null; latest_date: string; today_date: string;
  inventory_value?: number; low_stock_count?: number;
  delta_revenue_vs_prior7_pct?: number; delta_orders_vs_prior7_pct?: number;
  delta_aov_vs_prior7_pct?: number; delta_cancellation_rate_vs_prior7_pct?: number;
}
export interface TwinEvent { id: string; at: string; kind: string; title: string; effect: string; severity: string; tick?: number }
export interface TwinLive {
  latest_tick: { tick: number; at: string; kpis: KpiSnapshot; deltas_vs_prev: Record<string, number> } | null;
  events: TwinEvent[];
  history: { tick: number; at: string; kpis: { last7?: Partial<KpiAgg> } }[];
  entity_health: {
    low_stock: { id: string; name: string; stock_level: number; reorder_point: number }[];
    risky_suppliers: { id: string; name: string; on_time_rate: number; avg_transit_days: number }[];
    top_customers: { customer_id: string; name: string; segment: string; revenue: number; orders: number }[];
    recent_orders: { id: string; order_date: string; status: string; total_amount: number; region: string }[];
  };
}
export interface DailyPoint {
  date: string; revenue: number; orders_total: number; aov: number; cancellation_rate: number;
  on_time_rate?: number; active_customers: number; new_customers: number;
}
export interface ExecAnalytics {
  kpis: KpiSnapshot; series: DailyPoint[]; category_revenue: Record<string, number>;
  region_metrics: Record<string, { revenue: number; orders: number }>;
  generation_summary: { runs: number; events: number; pipeline_runs: number };
}
export interface SupplyChain {
  scorecard: { id: string; name: string; region: string; category: string; shipments: number; on_time_rate: number; avg_transit_days: number; reliability_score: number }[];
  series: { date: string; on_time_rate?: number; avg_transit_days?: number; shipments?: number }[];
  low_stock: { id: string; name: string; sku: string; category: string; stock_level: number; reorder_point: number }[];
  summary: { suppliers: number; products: number; inventory_value: number; avg_on_time: number };
}
export interface CustomerAnalytics {
  top: { customer_id: string; name: string; segment: string; region: string; orders: number; revenue: number }[];
  segments: { _id: string; customers: number; revenue: number }[]; total_customers: number;
}

export interface SimDay { date: string; orders: number; revenue: number; cancellations: number }
export interface SimTotals { revenue: number; orders: number; cancellations: number; gross_margin: number }
export interface Simulation {
  id: string; name: string; params: Record<string, number>; horizon_days: number;
  baseline_daily: SimDay[]; scenario_daily: SimDay[]; baseline_totals: SimTotals; scenario_totals: SimTotals;
  deltas_pct: Record<string, number>; drivers: { name: string; detail: string; contribution_pct: number }[];
  margin_ratio: number; created_at: string;
  model_card: { elasticity: number; elasticity_fitted_from_data: boolean; delay_cancel_sensitivity: number; delay_response_fitted_from_data: boolean; baseline_window_days: number; assumptions: string[] };
}

export interface Anomaly { id: string; metric: string; date: string; value: number; expected_median: number; score: number; severity: string; direction: string; status: string; detected_at: string }
export interface Fact { fact: string; source: string; kind: string; sample_ids?: string[]; regions?: { region: string; revenue: number; vs_window_avg_pct: number }[]; incidents?: { id: string; kind: string; severity: string; title: string }[]; series?: Record<string, number | string | null>[] }
export interface Hypothesis { hypothesis: string; confidence: number; basis: string; evidence: string[]; label: string }
export interface Investigation {
  id: string; anomaly_id: string; metric: string; date: string; status: string; facts: Fact[];
  hypotheses: Hypothesis[]; affected_record_count: number; affected_record_ids: string[];
  top_hypothesis: string; created_at: string; ai_narrative: string | null; ai_used: boolean;
}
export interface InvestigationSummary { id: string; anomaly_id: string; metric: string; date: string; status: string; top_hypothesis: string; affected_record_count: number; created_at: string; ai_used: boolean }

export interface GraphNode { id: string; type: string; label: string; weight: number; props: Record<string, unknown> }
export interface GraphEdge { source: string; target: string; rel: string }
export interface GraphOverview { node_count: number; edge_count: number; nodes_by_type: Record<string, number>; hubs: { id: string; label: string; type: string; degree: number }[]; nodes: GraphNode[]; edges: GraphEdge[] }
export interface ImpactSide { count: number; by_type: Record<string, number>; examples: Record<string, string[]> }
export interface GraphImpact { node: string; downstream: ImpactSide; upstream: ImpactSide; downstream_paths: string[]; upstream_paths: string[]; blast_radius: number }

export interface DriftReport { id: string; model_id: string; at: string; psi_by_feature: Record<string, number>; overall_psi: number; status: string; prediction_shift?: number | null }
export interface MlModel {
  id: string; name: string; task: string; algorithm: string; version: number; status: string;
  metrics: Record<string, number | string>; previous_metrics?: Record<string, number | string> | null;
  features: string[]; predictions: Record<string, number | string>[];
  extra: { segments?: { cluster: number; segment: string; customers: number; avg_revenue: number; avg_orders: number; avg_recency_days: number }[] };
  trained_on: { rows: number; at: string }; trained_at: string; drift_latest: DriftReport | null;
}

export interface Agent { id: string; name: string; focus: string; interval_seconds: number; status: string; runs: number; last_run_at: string | null }
export interface AgentFinding { severity: string; title: string; detail: string }
export interface AgentRun { id: string; agent_id: string; at: string; findings: AgentFinding[]; actions: string[]; summary: string; llm_used: boolean; duration_ms: number }
export interface AgentAction {
  id: string; agent_id: string; run_id: string; kind: string; title: string; detail: string; impact: string;
  status: string; params: Record<string, unknown>; proposed_at: string; decided_at: string | null;
  decided_by: string | null; note: string | null; result: string | null;
}
export interface AuditEntry { id: string; at: string; actor: string; action: string; target: string; detail: string }
export interface Incident { id: string; kind: string; severity: string; title: string; detail: string; entity_type: string; entity_id: string; status: string; detected_at: string; resolved_at: string | null }
export interface FaultEvidence { quarantine_rows?: Record<string, number>; orders_in_silver?: number; integrity?: { passed: boolean; orders_checked: number; violations: Record<string, number> }; consumer_lag?: number; flood_events_landed?: number; expected?: number }
export interface Fault { id: string; kind: string; target_layer: string; status: string; detail: string; injected_at: string; recovered_at: string | null; verification?: FaultEvidence; verified_at?: string }
export interface RecoveryRun { id: string; trigger: string; started_at: string; duration_ms: number; rows_attempted: number; outcome: Record<string, number>;
  open_quarantine_before: number; open_quarantine_after: number; integrity_after: { passed: boolean; orders_checked: number; violations: Record<string, number> };
  faults: { fault_id: string; kind: string; status: string }[]; examples: { entity_id: string; reason: string; outcome: string; note: string }[] }
export interface Catalog { datasets: Dataset[]; lineage: { source: string; target: string }[] }
