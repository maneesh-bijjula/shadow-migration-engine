export interface ParityFlags {
  match_round_half_up: boolean;
  match_utc_cutoff: boolean;
  match_null_discount_code: boolean;
  match_compound_discount: boolean;
  match_fx_truncation: boolean;
  match_line_tax_rounding: boolean;
  inject_v2_regression: boolean;
  inject_v2_latency_ms: number;
}

export interface EquivalenceRules {
  ignore_paths: string[];
  numeric_tolerance_cents: number;
  treat_null_equal_empty: boolean;
  unordered_array_paths: string[];
}

export interface MigrationState {
  stage: 'shadow' | 'canary_5' | 'canary_25' | 'full_100' | 'reverse_shadow' | string;
  canary_pct: number;
  canary_allowlist: string[];
  canary_denylist: string[];
  canary_regions: string[];
  sample_rate_pct: number;
  max_mismatch_rate_pct: number;
  max_error_rate_pct: number;
  max_p95_ratio: number;
  breaker_window: number;
  breaker_tripped: boolean;
  breaker_reason: string;
  parity_flags: ParityFlags;
  rules: EquivalenceRules;
  updated_at: string;
}

export interface ShadowSummary {
  total_executions: number;
  matched_count: number;
  mismatched_count: number;
  served_legacy: number;
  served_modern: number;
  total_drift_cents: number;
  open_clusters: number;
  recent_total: number;
  recent_mismatched: number;
}

export interface ShadowRecord {
  id: string;
  request_id: string;
  customer_id: string;
  region: string;
  currency: string;
  served_engine: string;
  matched: boolean;
  cluster_signature: string;
  category: string;
  dollar_drift_cents: number;
  legacy_total_cents: number;
  modern_total_cents: number;
  legacy_usd_cents: number;
  modern_usd_cents: number;
  latency_ms: number;
  modern_latency_ms: number;
  modern_error: boolean;
  created_at: string;
}

export interface BackfillJob {
  id: string;
  status: 'idle' | 'running' | 'paused' | 'completed' | 'failed_checksum' | string;
  total_rows: number;
  processed_rows: number;
  matched_rows: number;
  mismatched_rows: number;
  cursor_seq: number;
  chunk_size: number;
  legacy_sum_cents: number;
  modern_sum_cents: number;
  legacy_sha256: string;
  modern_sha256: string;
  duration_ms: number;
  updated_at: string;
}

export interface BackfillChunk {
  job_id: string;
  chunk_index: number;
  start_seq: number;
  end_seq: number;
  row_count: number;
  mismatch_count: number;
  legacy_sum_cents: number;
  modern_sum_cents: number;
  legacy_checksum: string;
  modern_checksum: string;
  status: 'match' | 'drift' | string;
  created_at: string;
}

export interface OverviewData {
  state: MigrationState;
  db_dialect: string;
  summary: ShadowSummary;
  match_rate_pct: number;
  recent_mismatch_pct: number;
  wilson_95_upper_pct: number;
  stat_recommended_n: number;
  recent_executions: ShadowRecord[];
  backfill: BackfillJob | null;
  metrics_snapshot: {
    proxy_served: Record<string, number>;
    avg_proxy_ms: number;
    shadow_enqueued: number;
    shadow_completed: number;
    shadow_dropped: number;
    shadow_matched: number;
    shadow_mismatched: number;
    shadow_queue_depth: number;
    mismatch_by_cat: Record<string, number>;
    breaker_trips: number;
    backfill_rows: number;
  };
  cutover_gate_blockers: Record<string, string[]>;
}

export interface FieldDiff {
  path: string;
  legacy: unknown;
  modern: unknown;
  kind: string;
  delta_num?: number;
}

export interface DiffCluster {
  signature: string;
  category: string;
  label: string;
  status: 'open' | 'accepted' | 'fixed' | string;
  occurrence_count: number;
  total_drift_cents: number;
  sample_req_json: string;
  sample_legacy_json: string;
  sample_modern_json: string;
  sample_diffs_json: string;
  first_seen_at: string;
  last_seen_at: string;
}

export interface AuditLogItem {
  id: string;
  event_type: string;
  actor: string;
  from_state: string;
  to_state: string;
  note: string;
  created_at: string;
}

export interface CohortStats {
  key: string;
  total: number;
  matched: number;
  mismatched: number;
  match_rate_pct: number;
  drift_cents: number;
}

export interface AnalyticsSnapshot {
  by_region: CohortStats[];
  by_currency: CohortStats[];
  latency: {
    legacy_p50_ms: number;
    legacy_p95_ms: number;
    legacy_p99_ms: number;
    modern_p50_ms: number;
    modern_p95_ms: number;
    modern_p99_ms: number;
    p95_ratio: number;
    error_count: number;
    error_pct: number;
  };
  series: Array<{
    label: string;
    total: number;
    mismatched: number;
    match_rate_pct: number;
    drift_cents: number;
  }>;
}

export interface WebhookDelivery {
  id: string;
  event_type: string;
  target_url: string;
  signature_sha256: string;
  payload_json: string;
  status: string;
  attempts: number;
  last_error: string;
  created_at: string;
}

export interface LedgerRow {
  idempotency_key: string;
  customer_id: string;
  amount_cents: number;
  currency: string;
  version: number;
  status: string;
  payload_hash: string;
  updated_at: string;
}

export interface LedgerDriftRow {
  idempotency_key: string;
  kind: string;
  drift_cents: number;
  legacy?: LedgerRow;
  modern?: LedgerRow;
}

export interface ReconciliationReport {
  total_legacy: number;
  total_modern: number;
  in_sync: number;
  missing_in_modern: number;
  missing_in_legacy: number;
  value_mismatch: number;
  version_skew: number;
  total_drift_cents: number;
  drifted_rows: LedgerDriftRow[];
}

export interface GenericShadowLog {
  id: string;
  method: string;
  path: string;
  status_legacy: number;
  status_modern: number;
  matched: boolean;
  diff_count: number;
  diffs_json: string;
  latency_legacy_ms: number;
  latency_modern_ms: number;
  created_at: string;
}

export interface CalibrationReport {
  pairs_checked: number;
  suggested_ignore_paths: string[];
  suggested_unordered_paths: string[];
  volatile_field_count: number;
}
