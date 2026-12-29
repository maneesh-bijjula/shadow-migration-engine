import { useCallback, useEffect, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  Code2,
  Copy,
  Database,
  Download,
  FileCode2,
  GitCompareArrows,
  History,
  Layers,
  PauseCircle,
  Play,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  ShieldCheck,
  Sliders,
  Sparkles,
  Trash2,
  XCircle,
} from 'lucide-react';
import { apiDownload, apiFetch } from './api';
import type {
  AnalyticsSnapshot,
  AuditLogItem,
  BackfillChunk,
  BackfillJob,
  CalibrationReport,
  DiffCluster,
  FieldDiff,
  GenericShadowLog,
  OverviewData,
  ParityFlags,
  ReconciliationReport,
  WebhookDelivery,
} from './types';

type Tab = 'cutover' | 'clusters' | 'backfill' | 'dualwrite' | 'rules' | 'audit' | 'metrics';

const STAGES = [
  { id: 'shadow', label: 'Shadow', pct: '0% live' },
  { id: 'canary_5', label: 'Canary 5%', pct: 'sticky hash' },
  { id: 'canary_25', label: 'Canary 25%', pct: 'checksum gate' },
  { id: 'full_100', label: 'Full 100%', pct: '0 open clusters' },
  { id: 'reverse_shadow', label: 'Reverse Shadow', pct: '95% Wilson CI' },
] as const;

const PARITY_META: Array<{ key: keyof ParityFlags; title: string; desc: string }> = [
  { key: 'match_round_half_up', title: 'Half-Up Rounding', desc: 'Match legacy half-away-from-zero instead of banker’s rounding.' },
  { key: 'match_utc_cutoff', title: 'UTC Promo Cutoff', desc: 'Evaluate promo expiration in UTC rather than customer timezone.' },
  { key: 'match_null_discount_code', title: 'Null→Empty Coercion', desc: 'Emit non-null false/"" on omitted discount codes.' },
  { key: 'match_compound_discount', title: 'Stacked Discounts', desc: 'Compound multiple promo codes multiplicatively.' },
  { key: 'match_fx_truncation', title: 'FX Cent Truncation', desc: 'Truncate sub-cent FX conversion remainders like legacy.' },
  { key: 'match_line_tax_rounding', title: 'Per-Line Tax Rounding', desc: 'Round tax per SKU line instead of weighted invoice subtotal.' },
];

function fmtUSD(cents: number | null | undefined): string {
  if (cents === null || cents === undefined) return '—';
  return (cents / 100).toLocaleString('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 2 });
}

function fmtTime(iso: string): string {
  if (!iso) return '—';
  try {
    return new Date(iso).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' });
  } catch {
    return iso;
  }
}

export default function App() {
  const [tab, setTab] = useState<Tab>('cutover');
  const [loading, setLoading] = useState(false);
  const [busy, setBusy] = useState(false);
  const [banner, setBanner] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null);

  const [overview, setOverview] = useState<OverviewData | null>(null);
  const [clusters, setClusters] = useState<DiffCluster[]>([]);
  const [selectedSig, setSelectedSig] = useState<string | null>(null);
  const [generatedTest, setGeneratedTest] = useState<{ filename: string; code: string } | null>(null);

  const [backfillJob, setBackfillJob] = useState<BackfillJob | null>(null);
  const [backfillChunks, setBackfillChunks] = useState<BackfillChunk[]>([]);
  const [histTotal, setHistTotal] = useState(1000);

  const [audit, setAudit] = useState<AuditLogItem[]>([]);
  const [analytics, setAnalytics] = useState<AnalyticsSnapshot | null>(null);
  const [webhooks, setWebhooks] = useState<WebhookDelivery[]>([]);
  const [webhookTarget, setWebhookTarget] = useState('');
  const [reconcile, setReconcile] = useState<ReconciliationReport | null>(null);
  const [proxyLogs, setProxyLogs] = useState<GenericShadowLog[]>([]);
  const [proxyMode, setProxyMode] = useState('builtin-demo');
  const [calibration, setCalibration] = useState<CalibrationReport | null>(null);
  const [promText, setPromText] = useState('');

  // Editable canary rings & preview draft
  const [allowlistText, setAllowlistText] = useState('');
  const [denylistText, setDenylistText] = useState('');
  const [regionsText, setRegionsText] = useState('');
  const [ringsInitialized, setRingsInitialized] = useState(false);
  const [previewCid, setPreviewCid] = useState('cust-1001');
  const [previewRegion, setPreviewRegion] = useState('US-EAST');
  const [previewResult, setPreviewResult] = useState<{ engine: string; reason: string; bucket: number } | null>(null);

  // Editable rules draft
  const [ignorePathsText, setIgnorePathsText] = useState('$.computed_at, $.engine_version, $.request_id');
  const [unorderedText, setUnorderedText] = useState('$.tax_lines');
  const [toleranceCents, setToleranceCents] = useState(0);
  const [nullEqEmpty, setNullEqEmpty] = useState(false);
  const [slaPct, setSlaPct] = useState(2.0);
  const [errorSlaPct, setErrorSlaPct] = useState(1.0);
  const [maxP95Ratio, setMaxP95Ratio] = useState(3.0);
  const [breakerWindow, setBreakerWindow] = useState(20);
  const [sampleRatePct, setSampleRatePct] = useState(100);
  const [rulesInitialized, setRulesInitialized] = useState(false);

  const flash = useCallback((kind: 'ok' | 'err', text: string) => {
    setBanner({ kind, text });
    window.setTimeout(() => setBanner((p) => (p?.text === text ? null : p)), 5000);
  }, []);

  const refreshAll = useCallback(async () => {
    setLoading(true);
    try {
      const [ov, cl, bf, aud, an, wh, dw, px] = await Promise.all([
        apiFetch<OverviewData>('/api/overview'),
        apiFetch<{ items: DiffCluster[] }>('/api/clusters'),
        apiFetch<{ total_historical_records: number; job: BackfillJob | null; chunks: BackfillChunk[] }>('/api/backfill'),
        apiFetch<{ items: AuditLogItem[] }>('/api/audit'),
        apiFetch<AnalyticsSnapshot>('/api/analytics'),
        apiFetch<{ items: WebhookDelivery[]; target_url?: string }>('/api/webhooks'),
        apiFetch<ReconciliationReport>('/api/dualwrite/reconcile'),
        apiFetch<{ items: GenericShadowLog[]; proxy_mode: string }>('/api/proxy/logs'),
      ]);
      setOverview(ov);
      setClusters(cl.items);
      setSelectedSig((prev) => (prev && cl.items.some((x) => x.signature === prev) ? prev : cl.items[0]?.signature ?? null));
      setHistTotal(bf.total_historical_records);
      setBackfillJob(bf.job);
      setBackfillChunks(bf.chunks);
      setAudit(aud.items);
      setAnalytics(an);
      setWebhooks(wh.items);
      setWebhookTarget(wh.target_url || 'internal://alert-sink');
      setReconcile(dw);
      setProxyLogs(px.items);
      setProxyMode(px.proxy_mode);

      if (!ringsInitialized) {
        setAllowlistText((ov.state.canary_allowlist || []).join(', '));
        setDenylistText((ov.state.canary_denylist || []).join(', '));
        setRegionsText((ov.state.canary_regions || []).join(', '));
        setRingsInitialized(true);
      }

      if (!rulesInitialized) {
        setIgnorePathsText((ov.state.rules.ignore_paths || []).join(', '));
        setUnorderedText((ov.state.rules.unordered_array_paths || []).join(', '));
        setToleranceCents(ov.state.rules.numeric_tolerance_cents || 0);
        setNullEqEmpty(Boolean(ov.state.rules.treat_null_equal_empty));
        setSlaPct(ov.state.max_mismatch_rate_pct);
        setErrorSlaPct(ov.state.max_error_rate_pct);
        setMaxP95Ratio(ov.state.max_p95_ratio);
        setBreakerWindow(ov.state.breaker_window);
        setSampleRatePct(ov.state.sample_rate_pct);
        setRulesInitialized(true);
      }

      const mRes = await fetch('/metrics');
      if (mRes.ok) setPromText(await mRes.text());
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Failed to load control plane');
    } finally {
      setLoading(false);
    }
  }, [flash, ringsInitialized, rulesInitialized]);

  useEffect(() => {
    void refreshAll();
  }, [refreshAll]);

  const runTraffic = async (count: number) => {
    if (busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<{ executed: number; matched: number; mismatched: number; breaker_fired: boolean }>(
        '/api/traffic/batch',
        { method: 'POST', body: JSON.stringify({ count }) }
      );
      if (res.breaker_fired) {
        flash('err', `Circuit breaker tripped during batch! Auto-rolled back to shadow (mismatched=${res.mismatched}/${res.executed}).`);
      } else {
        flash('ok', `Executed ${res.executed} shadow requests: ${res.matched} matched, ${res.mismatched} mismatched.`);
      }
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Batch failed');
    } finally {
      setBusy(false);
    }
  };

  const resetTraffic = async () => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/traffic/reset', { method: 'POST' });
      setGeneratedTest(null);
      flash('ok', 'Cleared shadow ledger and diff clusters.');
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Reset failed');
    } finally {
      setBusy(false);
    }
  };

  const updateParity = async (next: ParityFlags, msg: string) => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/parity', { method: 'PUT', body: JSON.stringify(next) });
      flash('ok', msg);
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Parity update failed');
    } finally {
      setBusy(false);
    }
  };

  const advanceStage = async (target: string) => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/cutover/advance', { method: 'POST', body: JSON.stringify({ target_stage: target }) });
      flash('ok', `Promoted live traffic to ${target}.`);
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Promotion blocked');
    } finally {
      setBusy(false);
    }
  };

  const rollbackStage = async () => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/cutover/rollback', { method: 'POST' });
      flash('ok', 'Emergency rollback complete — 100% traffic restored to legacy.');
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Rollback failed');
    } finally {
      setBusy(false);
    }
  };

  const clearBreaker = async () => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/cutover/clear-breaker', { method: 'POST' });
      flash('ok', 'Circuit breaker cleared and re-armed.');
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Failed to clear breaker');
    } finally {
      setBusy(false);
    }
  };

  const runBackfill = async (maxChunks: number) => {
    if (busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<{ job: BackfillJob }>('/api/backfill/run', {
        method: 'POST',
        body: JSON.stringify({ chunk_size: 100, max_chunks: maxChunks }),
      });
      flash(
        res.job.status === 'failed_checksum' ? 'err' : 'ok',
        `Backfill ${res.job.status}: ${res.job.processed_rows}/${res.job.total_rows} rows (mismatches=${res.job.mismatched_rows}).`
      );
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Backfill failed');
    } finally {
      setBusy(false);
    }
  };

  const resetBackfill = async () => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/backfill/reset', { method: 'POST' });
      flash('ok', 'Backfill job reset.');
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Reset failed');
    } finally {
      setBusy(false);
    }
  };

  const setClusterStatus = async (sig: string, status: 'open' | 'accepted' | 'fixed') => {
    try {
      await apiFetch(`/api/clusters/${sig}/status`, { method: 'POST', body: JSON.stringify({ status }) });
      flash('ok', `Marked cluster ${sig} as ${status}.`);
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Update failed');
    }
  };

  const generateTest = async (sig: string) => {
    try {
      const res = await apiFetch<{ filename: string; code: string }>(`/api/clusters/${sig}/test`);
      setGeneratedTest({ filename: res.filename, code: res.code });
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Failed to generate Go test');
    }
  };

  const replayCluster = async (sig: string) => {
    if (busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<{ matched: boolean; status: string }>(`/api/clusters/${sig}/replay`, { method: 'POST' });
      flash(
        res.matched ? 'ok' : 'err',
        res.matched
          ? res.status === 'fixed'
            ? `Cluster ${sig} replayed clean under current flags — status is fixed.`
            : `Cluster ${sig} replayed clean under current flags (status: ${res.status}).`
          : `Cluster ${sig} still diverges under current parity flags.`
      );
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Replay failed');
    } finally {
      setBusy(false);
    }
  };

  const reevaluateAllClusters = async () => {
    if (busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<{ checked: number; fixed: number; still_open: number }>('/api/clusters/reevaluate', { method: 'POST' });
      flash('ok', `Re-evaluated ${res.checked} open clusters: ${res.fixed} auto-marked fixed, ${res.still_open} still open.`);
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Re-evaluation failed');
    } finally {
      setBusy(false);
    }
  };

  const saveRings = async () => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/cutover/rings', {
        method: 'PUT',
        body: JSON.stringify({
          canary_allowlist: allowlistText.split(',').map((s) => s.trim()).filter(Boolean),
          canary_denylist: denylistText.split(',').map((s) => s.trim()).filter(Boolean),
          canary_regions: regionsText.split(',').map((s) => s.trim()).filter(Boolean),
        }),
      });
      flash('ok', 'Updated cohort canary allowlist, denylist, and region rings.');
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Failed to update rings');
    } finally {
      setBusy(false);
    }
  };

  const previewRoute = async () => {
    try {
      const res = await apiFetch<{ engine: string; reason: string; bucket: number }>(
        `/api/cutover/route?customer_id=${encodeURIComponent(previewCid)}&region=${encodeURIComponent(previewRegion)}`
      );
      setPreviewResult(res);
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Route preview failed');
    }
  };

  const simulateDualWrites = async (count: number) => {
    if (busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<{ written: number; drifted: number }>('/api/dualwrite/simulate', {
        method: 'POST',
        body: JSON.stringify({ count, inject_faults: true }),
      });
      flash('ok', `Wrote ${res.written} dual-write ledger mutations (${res.drifted} fault-injected drift).`);
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Dual-write simulation failed');
    } finally {
      setBusy(false);
    }
  };

  const repairLedgers = async (direction: 'legacy_to_modern' | 'modern_to_legacy', keys?: string[]) => {
    if (busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<{ result: { repaired: number; deleted: number } }>('/api/dualwrite/repair', {
        method: 'POST',
        body: JSON.stringify({ direction, keys: keys ?? [] }),
      });
      flash('ok', `Ledger repair (${direction}): updated ${res.result.repaired}, deleted ${res.result.deleted}.`);
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Repair failed');
    } finally {
      setBusy(false);
    }
  };

  const resetDualWrites = async () => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/dualwrite/reset', { method: 'POST' });
      flash('ok', 'Cleared dual-write ledgers.');
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Reset failed');
    } finally {
      setBusy(false);
    }
  };

  const runGenericProxyTest = async () => {
    if (busy) return;
    setBusy(true);
    try {
      const r = await fetch('/proxy/v1/orders', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Shadow-Ignore-Paths': '$.computed_at,$.engine_version' },
        body: JSON.stringify({ order_id: `ord-${Math.floor(Math.random() * 9000) + 1000}` }),
      });
      const matched = r.headers.get('X-Shadow-Matched');
      const diffs = r.headers.get('X-Shadow-Diff-Count');
      flash('ok', `Proxied POST /proxy/v1/orders → HTTP ${r.status} (matched=${matched}, diffs=${diffs}).`);
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Proxy request failed');
    } finally {
      setBusy(false);
    }
  };

  const runCalibration = async () => {
    if (busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<CalibrationReport>('/api/calibration/run', {
        method: 'POST',
        body: JSON.stringify({ count: 16 }),
      });
      setCalibration(res);
      flash('ok', `Diffy A/A scanned ${res.pairs_checked} pairs — found ${res.volatile_field_count} volatile path(s).`);
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Calibration failed');
    } finally {
      setBusy(false);
    }
  };

  const applyCalibration = async () => {
    if (!calibration || busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<{ rules: { ignore_paths: string[]; unordered_array_paths: string[] } }>('/api/calibration/apply', {
        method: 'POST',
        body: JSON.stringify({
          ignore_paths: calibration.suggested_ignore_paths,
          unordered_paths: calibration.suggested_unordered_paths,
        }),
      });
      setIgnorePathsText(res.rules.ignore_paths.join(', '));
      setUnorderedText(res.rules.unordered_array_paths.join(', '));
      flash('ok', 'Applied Diffy-discovered volatile rules.');
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Failed to apply calibration rules');
    } finally {
      setBusy(false);
    }
  };

  const saveRules = async () => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch('/api/rules', {
        method: 'PUT',
        body: JSON.stringify({
          rules: {
            ignore_paths: ignorePathsText.split(',').map((s) => s.trim()).filter(Boolean),
            unordered_array_paths: unorderedText.split(',').map((s) => s.trim()).filter(Boolean),
            numeric_tolerance_cents: Number(toleranceCents),
            treat_null_equal_empty: nullEqEmpty,
          },
          max_mismatch_rate_pct: Number(slaPct),
          max_error_rate_pct: Number(errorSlaPct),
          max_p95_ratio: Number(maxP95Ratio),
          breaker_window: Number(breakerWindow),
          sample_rate_pct: Number(sampleRatePct),
        }),
      });
      flash('ok', 'Saved equivalence rules & circuit-breaker SLA.');
      await refreshAll();
    } catch (err) {
      flash('err', err instanceof Error ? err.message : 'Failed to save rules');
    } finally {
      setBusy(false);
    }
  };

  const st = overview?.state;
  const sum = overview?.summary;
  const selectedCluster = clusters.find((c) => c.signature === selectedSig) ?? clusters[0] ?? null;
  let parsedDiffs: FieldDiff[] = [];
  if (selectedCluster) {
    try {
      parsedDiffs = JSON.parse(selectedCluster.sample_diffs_json) as FieldDiff[];
    } catch {
      parsedDiffs = [];
    }
  }

  const bfPct = backfillJob && backfillJob.total_rows > 0
    ? Math.round((backfillJob.processed_rows / backfillJob.total_rows) * 100)
    : 0;

  return (
    <div className="mx-auto max-w-[1440px] px-4 py-5 sm:px-6 lg:px-8">
      {/* Header */}
      <header className="mb-5 flex flex-col gap-3 border-b border-slate-800/80 pb-4 lg:flex-row lg:items-center lg:justify-between">
        <div className="flex items-center gap-3">
          <div className="flex h-10 w-10 items-center justify-center rounded-xl border border-cyan-500/40 bg-cyan-500/10 text-cyan-300">
            <GitCompareArrows className="h-5 w-5" />
          </div>
          <div>
            <h1 className="text-lg font-semibold tracking-tight text-white">Shadow Migration Engine</h1>
            <p className="text-xs text-slate-400">
              Dual-execution shadow proxy · Equivalence diffing · Checksummed backfill · Canary cutover breaker
            </p>
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-2 lg:flex-nowrap">
          <span
            className={`whitespace-nowrap rounded-lg border px-2.5 py-1.5 text-[11px] font-mono font-semibold uppercase ${
              st?.breaker_tripped
                ? 'border-rose-500/50 bg-rose-500/15 text-rose-300'
                : st?.stage === 'full_100'
                  ? 'border-emerald-500/40 bg-emerald-500/15 text-emerald-300'
                  : 'border-cyan-500/35 bg-cyan-500/10 text-cyan-300'
            }`}
          >
            {st?.breaker_tripped ? 'BREAKER TRIPPED' : `${st?.stage ?? 'shadow'} (${st?.canary_pct ?? 0}%)`}
          </span>
          <span className="whitespace-nowrap rounded-lg border border-slate-800 bg-slate-900/70 px-2.5 py-1.5 text-[11px] font-mono text-slate-300">
            go · {overview?.db_dialect ?? 'sqlite'}
          </span>
          <button
            type="button"
            disabled={busy}
            onClick={() => void runTraffic(200)}
            className="inline-flex cursor-pointer items-center gap-1.5 whitespace-nowrap rounded-lg bg-cyan-500 px-3 py-1.5 text-xs font-semibold text-slate-950 hover:bg-cyan-400 disabled:opacity-60"
          >
            <Play className="h-3.5 w-3.5 fill-current" />
            Run 200 Shadow Txns
          </button>
          <button
            type="button"
            onClick={() => void refreshAll()}
            className="inline-flex cursor-pointer items-center gap-1.5 whitespace-nowrap rounded-lg border border-slate-800 bg-slate-900/80 px-3 py-1.5 text-xs font-medium text-slate-300 hover:border-slate-600 hover:text-white"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
            Refresh
          </button>
        </div>
      </header>

      {banner && (
        <div
          role="status"
          className={`mb-4 flex items-center gap-2 rounded-lg border px-3 py-2 text-xs font-medium ${
            banner.kind === 'ok'
              ? 'border-emerald-500/35 bg-emerald-500/10 text-emerald-200'
              : 'border-rose-500/40 bg-rose-500/10 text-rose-200'
          }`}
        >
          {banner.kind === 'ok' ? <CheckCircle2 className="h-4 w-4 shrink-0" /> : <XCircle className="h-4 w-4 shrink-0" />}
          <span>{banner.text}</span>
        </div>
      )}

      {st?.breaker_tripped && (
        <div
          role="alert"
          className="mb-4 flex flex-wrap items-center justify-between gap-3 rounded-xl border border-rose-500/45 bg-rose-500/10 p-3.5 text-xs text-rose-200"
        >
          <div className="flex items-start gap-2">
            <ShieldAlert className="mt-0.5 h-4 w-4 shrink-0 text-rose-400" />
            <div>
              <div className="font-semibold">Automatic Circuit Breaker Tripped — Traffic Snapped to Legacy</div>
              <div>{st.breaker_reason}</div>
            </div>
          </div>
          <button
            type="button"
            onClick={() => void clearBreaker()}
            className="cursor-pointer rounded-lg border border-rose-400/50 bg-rose-500/20 px-3 py-1.5 text-xs font-semibold text-white hover:bg-rose-500/30"
          >
            Clear Breaker
          </button>
        </div>
      )}

      {/* KPI Strip */}
      <section className="mb-5 grid grid-cols-2 gap-3 md:grid-cols-3 lg:grid-cols-6">
        <Kpi label="Total Txns" value={String(sum?.total_executions ?? 0)} sub={`L:${sum?.served_legacy ?? 0} · M:${sum?.served_modern ?? 0}`} />
        <Kpi
          label="Parity Match Rate"
          value={`${(overview?.match_rate_pct ?? 100).toFixed(1)}%`}
          sub={`recent err ${(overview?.recent_mismatch_pct ?? 0).toFixed(1)}%`}
          accent={(overview?.match_rate_pct ?? 100) >= 99 ? 'text-emerald-300' : 'text-amber-300'}
        />
        <Kpi label="Open Clusters" value={String(sum?.open_clusters ?? 0)} sub={`${clusters.length} total signatures`} accent={sum?.open_clusters ? 'text-rose-300' : 'text-emerald-300'} />
        <Kpi label="Total $ Drift" value={fmtUSD(sum?.total_drift_cents)} sub="minor-unit cumulative" accent={sum?.total_drift_cents ? 'text-amber-300' : 'text-emerald-300'} />
        <Kpi
          label="Backfill Checksum"
          value={backfillJob ? backfillJob.status.replace('_', ' ').toUpperCase() : 'IDLE'}
          sub={backfillJob ? `${backfillJob.processed_rows}/${backfillJob.total_rows} rows` : `${histTotal} historical`}
          accent={backfillJob?.status === 'completed' ? 'text-emerald-300' : backfillJob?.status === 'failed_checksum' ? 'text-rose-300' : 'text-cyan-300'}
        />
        <Kpi
          label="Proxy Overhead"
          value={`${(overview?.metrics_snapshot.avg_proxy_ms ?? 0).toFixed(2)} ms`}
          sub={`drops: ${overview?.metrics_snapshot.shadow_dropped ?? 0} · trips: ${overview?.metrics_snapshot.breaker_trips ?? 0}`}
          accent="text-cyan-300"
        />
      </section>

      {/* Tabs */}
      <nav role="tablist" aria-label="Migration console sections" className="mb-5 flex gap-1 overflow-x-auto rounded-xl border border-slate-800/80 bg-slate-900/60 p-1">
        {(
          [
            ['cutover', 'Shadow Traffic & Cutover', GitCompareArrows],
            ['clusters', `Diff Clusters (${sum?.open_clusters ?? 0})`, AlertTriangle],
            ['backfill', 'Backfill & Checksums', Database],
            ['dualwrite', `Dual-Write & Proxy (${reconcile?.drifted_rows.length ?? 0})`, Layers],
            ['rules', 'Equivalence Rules', Sliders],
            ['audit', `Audit Log (${audit.length})`, History],
            ['metrics', 'Metrics & Runbook', Activity],
          ] as const
        ).map(([id, label, Icon]) => (
          <button
            key={id}
            role="tab"
            aria-selected={tab === id}
            type="button"
            onClick={() => setTab(id)}
            className={`inline-flex cursor-pointer items-center gap-2 whitespace-nowrap rounded-lg px-3.5 py-2 text-xs font-medium transition ${
              tab === id
                ? 'bg-cyan-500/15 text-cyan-200 ring-1 ring-cyan-500/30'
                : 'text-slate-400 hover:bg-slate-800/70 hover:text-slate-200'
            }`}
          >
            <Icon className="h-3.5 w-3.5" />
            {label}
          </button>
        ))}
      </nav>

      {/* 1. Shadow Traffic & Cutover */}
      {tab === 'cutover' && st && (
        <div className="space-y-5">
          {/* Cutover Stage Rail */}
          <div className="rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5">
            <div className="mb-4 flex flex-col gap-2 lg:flex-row lg:items-start lg:justify-between">
              <div className="min-w-0">
                <div className="flex flex-wrap items-center gap-2">
                  <h2 className="text-sm font-semibold text-white">Canary Cutover Pipeline (Server-Enforced Safety Gates)</h2>
                  <span className="rounded border border-slate-700 bg-slate-950 px-2 py-0.5 font-mono text-[10px] text-cyan-300">
                    Wilson 95% CI: {(overview?.wilson_95_upper_pct ?? 100).toFixed(2)}% (rec n≈{overview?.stat_recommended_n ?? 189})
                  </span>
                </div>
                <p className="mt-0.5 text-xs text-slate-400">
                  Triple-SLA breaker rolls back if errors &gt; {st.max_error_rate_pct.toFixed(1)}%, mismatches &gt; {st.max_mismatch_rate_pct.toFixed(1)}%, or p95 &gt; {st.max_p95_ratio.toFixed(1)}× baseline (&gt;50 ms).
                </p>
              </div>
              <div className="flex shrink-0 flex-nowrap gap-2">
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void resetTraffic()}
                  className="inline-flex cursor-pointer items-center gap-1 whitespace-nowrap rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-300 hover:border-slate-500"
                >
                  <Trash2 className="h-3.5 w-3.5" />
                  Clear Ledger
                </button>
                <button
                  type="button"
                  disabled={busy || st.stage === 'shadow'}
                  onClick={() => void rollbackStage()}
                  className="inline-flex cursor-pointer items-center gap-1 whitespace-nowrap rounded-lg border border-rose-500/40 bg-rose-500/15 px-3 py-1.5 text-xs font-semibold text-rose-200 hover:bg-rose-500/25 disabled:opacity-40"
                >
                  <RotateCcw className="h-3.5 w-3.5" />
                  Emergency Rollback
                </button>
              </div>
            </div>

            <div className="grid gap-3 md:grid-cols-5">
              {STAGES.map((stage, idx) => {
                const active = st.stage === stage.id;
                const blockers = overview?.cutover_gate_blockers?.[stage.id] ?? [];
                const canPromote = stage.id !== 'shadow' && !active;
                return (
                  <div
                    key={stage.id}
                    className={`flex flex-col justify-between rounded-xl border p-3.5 ${
                      active
                        ? 'border-cyan-500/60 bg-cyan-500/10'
                        : 'border-slate-800 bg-slate-950/70'
                    }`}
                  >
                    <div>
                      <div className="flex items-center justify-between text-xs">
                        <span className="font-semibold text-white">{idx + 1}. {stage.label}</span>
                        {active && <span className="rounded bg-cyan-500/20 px-1.5 py-0.5 font-mono text-[10px] text-cyan-200">ACTIVE</span>}
                      </div>
                      <div className="mt-0.5 text-[11px] text-slate-400">{stage.pct}</div>
                      {canPromote && blockers.length > 0 && (
                        <ul className="mt-2 space-y-1 text-[10px] text-amber-300/90">
                          {blockers.map((b, i) => <li key={i}>• {b}</li>)}
                        </ul>
                      )}
                      {canPromote && blockers.length === 0 && (
                        <div className="mt-2 flex items-center gap-1 text-[10px] text-emerald-300">
                          <ShieldCheck className="h-3 w-3" /> All gates green
                        </div>
                      )}
                    </div>
                    {canPromote && (
                      <button
                        type="button"
                        disabled={busy}
                        onClick={() => void advanceStage(stage.id)}
                        className={`mt-3 inline-flex w-full cursor-pointer items-center justify-center gap-1 rounded-lg px-2.5 py-1.5 text-[11px] font-semibold ${
                          blockers.length === 0
                            ? 'bg-emerald-500 text-slate-950 hover:bg-emerald-400'
                            : 'border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500'
                        }`}
                      >
                        Promote <ArrowRight className="h-3 w-3" />
                      </button>
                    )}
                  </div>
                );
              })}
            </div>
          </div>

          {/* Ring-Based Cohort Canaries */}
          <div className="rounded-2xl border border-slate-800/80 bg-slate-900/60 p-4">
            <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
              <div>
                <h2 className="text-sm font-semibold text-white">Ring-Based Cohort Canaries</h2>
                <p className="text-[11px] text-slate-400">
                  Precedence: Breaker → Shadow → Denylist (pinned legacy) → Allowlist (beta modern) → Full/Reverse → Region Ring → FNV-1a %.
                </p>
              </div>
              <button
                type="button"
                disabled={busy}
                onClick={() => void saveRings()}
                className="cursor-pointer rounded-lg border border-cyan-500/40 bg-cyan-500/10 px-3 py-1.5 text-xs font-medium text-cyan-200 hover:bg-cyan-500/20 disabled:opacity-60"
              >
                Save Rings
              </button>
            </div>
            <div className="grid gap-3 md:grid-cols-4 text-xs">
              <label className="space-y-1">
                <span className="text-[11px] text-slate-400">Allowlist (force modern)</span>
                <input value={allowlistText} onChange={(e) => setAllowlistText(e.target.value)} placeholder="beta-1, internal-qa" className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-[11px] text-slate-100" />
              </label>
              <label className="space-y-1">
                <span className="text-[11px] text-slate-400">Denylist (pin legacy)</span>
                <input value={denylistText} onChange={(e) => setDenylistText(e.target.value)} placeholder="vip-acme, gov-01" className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-[11px] text-slate-100" />
              </label>
              <label className="space-y-1">
                <span className="text-[11px] text-slate-400">Region Ring Filter</span>
                <input value={regionsText} onChange={(e) => setRegionsText(e.target.value)} placeholder="US-EAST, CA-ON" className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-[11px] text-slate-100" />
              </label>
              <div className="space-y-1">
                <span className="text-[11px] text-slate-400">Route Decision Preview</span>
                <div className="flex gap-1.5">
                  <input value={previewCid} onChange={(e) => setPreviewCid(e.target.value)} className="w-full min-w-0 rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-[11px] text-slate-100" />
                  <input value={previewRegion} onChange={(e) => setPreviewRegion(e.target.value)} className="w-20 shrink-0 rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-[11px] text-slate-100" />
                  <button type="button" onClick={() => void previewRoute()} className="shrink-0 cursor-pointer rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1.5 text-[11px] text-white hover:bg-slate-700">
                    Test
                  </button>
                </div>
                {previewResult && (
                  <div className="font-mono text-[10px] text-cyan-300">
                    → {previewResult.engine} ({previewResult.reason}, b={previewResult.bucket})
                  </div>
                )}
              </div>
            </div>
          </div>

          <div className="grid gap-5 lg:grid-cols-12">
            {/* Parity Flags */}
            <div className="space-y-3 rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5 lg:col-span-5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <h2 className="text-sm font-semibold text-white">Modern Engine Parity Flags</h2>
                <button
                  type="button"
                  disabled={busy}
                  onClick={() =>
                    void updateParity(
                      {
                        match_round_half_up: true,
                        match_utc_cutoff: true,
                        match_null_discount_code: true,
                        match_compound_discount: true,
                        match_fx_truncation: true,
                        match_line_tax_rounding: true,
                        inject_v2_regression: false,
                        inject_v2_latency_ms: 0,
                      },
                      'Enabled all legacy parity compatibility flags.'
                    )
                  }
                  className="cursor-pointer rounded border border-emerald-500/35 bg-emerald-500/10 px-2 py-1 text-[10px] font-medium text-emerald-300 hover:bg-emerald-500/20"
                >
                  Converge All
                </button>
              </div>
              <div className="space-y-2">
                {PARITY_META.map((item) => {
                  const enabled = Boolean(st.parity_flags[item.key]);
                  return (
                    <label key={item.key} className="flex cursor-pointer items-center justify-between gap-3 rounded-xl border border-slate-800 bg-slate-950/70 px-3 py-2.5 text-xs">
                      <div>
                        <div className="font-medium text-slate-100">{item.title}</div>
                        <div className="text-[11px] text-slate-400">{item.desc}</div>
                      </div>
                      <input
                        type="checkbox"
                        checked={enabled}
                        onChange={(e) =>
                          void updateParity(
                            { ...st.parity_flags, [item.key]: e.target.checked },
                            `${item.title}: ${e.target.checked ? 'enabled' : 'disabled'}.`
                          )
                        }
                        className="h-4 w-4 accent-emerald-400"
                      />
                    </label>
                  );
                })}
                <label className="flex cursor-pointer items-center justify-between gap-3 rounded-xl border border-rose-500/35 bg-rose-500/10 px-3 py-2.5 text-xs">
                  <div>
                    <div className="font-semibold text-rose-200">Inject Broken v2 Regression</div>
                    <div className="text-[11px] text-rose-200/80">Adds phantom $19.99 surcharge to test automatic circuit breaker rollback during canary.</div>
                  </div>
                  <input
                    type="checkbox"
                    checked={st.parity_flags.inject_v2_regression}
                    onChange={(e) =>
                      void updateParity(
                        { ...st.parity_flags, inject_v2_regression: e.target.checked },
                        e.target.checked ? 'Injected broken v2 regression!' : 'Removed broken v2 regression.'
                      )
                    }
                    className="h-4 w-4 accent-rose-500"
                  />
                </label>
                <label className="flex cursor-pointer items-center justify-between gap-3 rounded-xl border border-amber-500/35 bg-amber-500/10 px-3 py-2.5 text-xs">
                  <div>
                    <div className="font-semibold text-amber-200">Inject v2 Latency Spike (+80ms)</div>
                    <div className="text-[11px] text-amber-200/80">Simulates performance regression on mathematically identical responses.</div>
                  </div>
                  <input
                    type="checkbox"
                    checked={st.parity_flags.inject_v2_latency_ms > 0}
                    onChange={(e) =>
                      void updateParity(
                        { ...st.parity_flags, inject_v2_latency_ms: e.target.checked ? 80 : 0 },
                        e.target.checked ? 'Injected +80ms latency spike on modern engine.' : 'Cleared latency spike.'
                      )
                    }
                    className="h-4 w-4 accent-amber-400"
                  />
                </label>
              </div>
            </div>

            {/* Recent Shadow Stream */}
            <div className="rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5 lg:col-span-7">
              <div className="mb-3 flex items-center justify-between">
                <h2 className="text-sm font-semibold text-white">Recent Shadow Comparisons</h2>
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void runTraffic(30)}
                  className="cursor-pointer rounded border border-cyan-500/35 bg-cyan-500/10 px-2.5 py-1 text-[11px] font-medium text-cyan-200 hover:bg-cyan-500/20"
                >
                  +30 Txns
                </button>
              </div>
              <div className="max-h-[430px] overflow-auto rounded-xl border border-slate-800">
                <table className="w-full text-left text-xs">
                  <thead className="sticky top-0 bg-slate-950 text-[11px] text-slate-400">
                    <tr>
                      <th className="px-3 py-2">Request</th>
                      <th className="px-3 py-2">Cohort</th>
                      <th className="px-3 py-2">Served</th>
                      <th className="px-3 py-2">Result</th>
                      <th className="px-3 py-2 text-right">Modern ms</th>
                      <th className="px-3 py-2 text-right">Legacy USD</th>
                      <th className="px-3 py-2 text-right">Drift</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/80 font-mono text-[11px]">
                    {(overview?.recent_executions ?? []).length === 0 && (
                      <tr>
                        <td colSpan={7} className="px-3 py-10 text-center font-sans text-xs text-slate-500">
                          Click <strong className="text-cyan-300">Run 200 Shadow Txns</strong> to stream traffic through both Legacy and Modern engines.
                        </td>
                      </tr>
                    )}
                    {(overview?.recent_executions ?? []).map((r) => (
                      <tr key={r.id}>
                        <td className="px-3 py-2 text-slate-200">{r.request_id}</td>
                        <td className="px-3 py-2 text-slate-400 whitespace-nowrap">{r.region || '—'} · {r.currency || 'USD'}</td>
                        <td className="px-3 py-2">
                          <span className={`rounded px-1.5 py-0.5 text-[10px] ${r.served_engine === 'modern' ? 'bg-emerald-500/15 text-emerald-300' : 'bg-slate-800 text-slate-300'}`}>
                            {r.served_engine}
                          </span>
                        </td>
                        <td className="px-3 py-2">
                          {r.modern_error ? (
                            <span className="rounded bg-rose-500/20 px-1.5 py-0.5 text-[10px] text-rose-300">ERR</span>
                          ) : r.matched ? (
                            <span className="text-emerald-400">MATCH</span>
                          ) : (
                            <span className="text-amber-300">{r.category}</span>
                          )}
                        </td>
                        <td className={`px-3 py-2 text-right ${r.modern_latency_ms > 50 ? 'text-amber-300' : 'text-slate-400'}`}>
                          {r.modern_latency_ms.toFixed(2)}
                        </td>
                        <td className="px-3 py-2 text-right text-slate-300">{fmtUSD(r.legacy_usd_cents)}</td>
                        <td className={`px-3 py-2 text-right ${r.dollar_drift_cents > 0 ? 'text-rose-300' : 'text-slate-500'}`}>
                          {r.dollar_drift_cents > 0 ? fmtUSD(r.dollar_drift_cents) : '—'}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
        </div>
      )}

      {/* 2. Diff Clusters */}
      {tab === 'clusters' && (
        <div className="grid gap-5 lg:grid-cols-12">
          <div className="space-y-2 rounded-2xl border border-slate-800/80 bg-slate-900/60 p-4 lg:col-span-5">
            <div className="mb-2 flex items-center justify-between">
              <h2 className="text-sm font-semibold text-white">Root-Cause Mismatch Clusters</h2>
              {clusters.some((c) => c.status === 'open') && (
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void reevaluateAllClusters()}
                  className="cursor-pointer rounded border border-emerald-500/35 bg-emerald-500/10 px-2 py-1 text-[10px] font-medium text-emerald-300 hover:bg-emerald-500/20 disabled:opacity-60"
                >
                  Re-verify All Open
                </button>
              )}
            </div>
            {clusters.length === 0 && (
              <p className="py-12 text-center text-xs text-slate-500">No mismatch clusters recorded. Run a shadow traffic batch with parity flags off to inspect diffs.</p>
            )}
            {clusters.map((c) => {
              const active = selectedCluster?.signature === c.signature;
              return (
                <button
                  key={c.signature}
                  type="button"
                  onClick={() => {
                    setSelectedSig(c.signature);
                    setGeneratedTest(null);
                  }}
                  className={`w-full cursor-pointer rounded-xl border p-3 text-left transition ${
                    active ? 'border-cyan-500/50 bg-cyan-500/10' : 'border-slate-800 bg-slate-950/70 hover:border-slate-700'
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono text-xs font-semibold text-white">{c.category}</span>
                    <span
                      className={`rounded-full px-2 py-0.5 text-[10px] font-medium uppercase ${
                        c.status === 'open'
                          ? 'bg-rose-500/15 text-rose-300'
                          : c.status === 'fixed'
                            ? 'bg-emerald-500/15 text-emerald-300'
                            : 'bg-amber-500/15 text-amber-300'
                      }`}
                    >
                      {c.status}
                    </span>
                  </div>
                  <div className="mt-1 text-xs text-slate-300">{c.label}</div>
                  <div className="mt-2 flex justify-between font-mono text-[11px] text-slate-400">
                    <span>{c.occurrence_count} occurrences</span>
                    <span className="text-amber-300">{fmtUSD(c.total_drift_cents)} drift</span>
                  </div>
                </button>
              );
            })}
          </div>

          <div className="rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5 lg:col-span-7">
            {!selectedCluster ? (
              <p className="py-16 text-center text-xs text-slate-500">Select a cluster to inspect JSONPath diffs and generate a Go regression test.</p>
            ) : (
              <div className="space-y-4">
                <div className="flex flex-wrap items-start justify-between gap-3">
                  <div>
                    <h3 className="text-base font-semibold text-white">{selectedCluster.label}</h3>
                    <div className="font-mono text-[11px] text-cyan-300">
                      {selectedCluster.signature} · {selectedCluster.occurrence_count} hits · {fmtUSD(selectedCluster.total_drift_cents)} total drift
                    </div>
                  </div>
                  <div className="flex flex-wrap gap-1.5">
                    <button
                      type="button"
                      onClick={() => void setClusterStatus(selectedCluster.signature, 'fixed')}
                      className="cursor-pointer rounded-lg bg-emerald-500/15 px-2.5 py-1 text-[11px] font-medium text-emerald-300 hover:bg-emerald-500/25"
                    >
                      Mark Fixed
                    </button>
                    <button
                      type="button"
                      onClick={() => void setClusterStatus(selectedCluster.signature, 'accepted')}
                      className="cursor-pointer rounded-lg bg-amber-500/15 px-2.5 py-1 text-[11px] font-medium text-amber-300 hover:bg-amber-500/25"
                    >
                      Accept Drift
                    </button>
                    <button
                      type="button"
                      disabled={busy}
                      onClick={() => void replayCluster(selectedCluster.signature)}
                      className="inline-flex cursor-pointer items-center gap-1 rounded-lg border border-emerald-500/40 bg-emerald-500/10 px-2.5 py-1 text-[11px] font-medium text-emerald-200 hover:bg-emerald-500/20"
                    >
                      <Play className="h-3 w-3 fill-current" />
                      Replay
                    </button>
                    <button
                      type="button"
                      onClick={() => void generateTest(selectedCluster.signature)}
                      className="inline-flex cursor-pointer items-center gap-1 rounded-lg bg-cyan-500 px-2.5 py-1 text-[11px] font-semibold text-slate-950 hover:bg-cyan-400"
                    >
                      <FileCode2 className="h-3.5 w-3.5" />
                      Generate Go Test
                    </button>
                  </div>
                </div>

                <div className="overflow-x-auto rounded-xl border border-slate-800">
                  <table className="w-full text-left text-xs">
                    <thead className="bg-slate-950 text-[11px] text-slate-400">
                      <tr>
                        <th className="px-3 py-2">JSONPath</th>
                        <th className="px-3 py-2">Kind</th>
                        <th className="px-3 py-2">Legacy</th>
                        <th className="px-3 py-2">Modern</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800/80 font-mono text-[11px]">
                      {parsedDiffs.map((d, i) => (
                        <tr key={i}>
                          <td className="px-3 py-2 text-white">{d.path}</td>
                          <td className="px-3 py-2 text-cyan-300">{d.kind}</td>
                          <td className="px-3 py-2 text-rose-300">{JSON.stringify(d.legacy)}</td>
                          <td className="px-3 py-2 text-emerald-300">{JSON.stringify(d.modern)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>

                <div className="space-y-1.5">
                  <div className="text-xs font-semibold text-slate-300">Redacted Captured Request (PII Masked)</div>
                  <pre className="max-h-40 overflow-auto rounded-xl border border-slate-800 bg-slate-950 p-3 font-mono text-[10px] text-slate-300">
                    {selectedCluster.sample_req_json}
                  </pre>
                </div>

                {generatedTest && (
                  <div className="space-y-2 rounded-xl border border-cyan-500/35 bg-cyan-500/5 p-3">
                    <div className="flex items-center justify-between text-xs">
                      <span className="inline-flex items-center gap-1.5 font-mono text-cyan-200">
                        <Code2 className="h-3.5 w-3.5" />
                        {generatedTest.filename}
                      </span>
                      <div className="flex gap-1.5">
                        <button
                          type="button"
                          onClick={() => {
                            void navigator.clipboard.writeText(generatedTest.code);
                            flash('ok', `Copied ${generatedTest.filename} to clipboard.`);
                          }}
                          className="inline-flex cursor-pointer items-center gap-1 rounded border border-cyan-500/40 px-2 py-0.5 text-[11px] text-cyan-200 hover:bg-cyan-500/15"
                        >
                          <Copy className="h-3 w-3" /> Copy
                        </button>
                        <button
                          type="button"
                          onClick={() => {
                            const blob = new Blob([generatedTest.code], { type: 'text/plain;charset=utf-8' });
                            const url = URL.createObjectURL(blob);
                            const a = document.createElement('a');
                            a.href = url;
                            a.download = generatedTest.filename;
                            document.body.appendChild(a);
                            a.click();
                            a.remove();
                            URL.revokeObjectURL(url);
                          }}
                          className="inline-flex cursor-pointer items-center gap-1 rounded border border-emerald-500/40 px-2 py-0.5 text-[11px] text-emerald-200 hover:bg-emerald-500/15"
                        >
                          <Download className="h-3 w-3" /> Download .go
                        </button>
                      </div>
                    </div>
                    <pre className="max-h-64 overflow-auto rounded-lg bg-slate-950 p-3 font-mono text-[10px] text-emerald-200">
                      {generatedTest.code}
                    </pre>
                  </div>
                )}
              </div>
            )}
          </div>
        </div>
      )}

      {/* 3. Backfill & Checksums */}
      {tab === 'backfill' && (
        <div className="space-y-5">
          <div className="rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div>
                <h2 className="text-sm font-semibold text-white">Resumable Chunked Historical Backfill ({histTotal} Records)</h2>
                <p className="text-xs text-slate-400">
                  Streams chunks in cursor order, persists progress after each 100-row chunk, and verifies exact integer-cent totals + SHA-256 checksums.
                </p>
              </div>
              <div className="flex flex-wrap gap-2">
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void runBackfill(4)}
                  className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-amber-500/40 bg-amber-500/10 px-3 py-1.5 text-xs font-medium text-amber-200 hover:bg-amber-500/20 disabled:opacity-60"
                >
                  <PauseCircle className="h-3.5 w-3.5" />
                  Run 4 Chunks (Simulate Pause)
                </button>
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void runBackfill(0)}
                  className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg bg-emerald-500 px-3.5 py-1.5 text-xs font-semibold text-slate-950 hover:bg-emerald-400 disabled:opacity-60"
                >
                  <Play className="h-3.5 w-3.5 fill-current" />
                  {backfillJob?.status === 'paused' ? 'Resume to Completion' : 'Run Full Backfill'}
                </button>
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void resetBackfill()}
                  className="cursor-pointer rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-300"
                >
                  Reset
                </button>
              </div>
            </div>

            {backfillJob && (
              <div className="mt-5 space-y-4">
                <div>
                  <div className="mb-1 flex justify-between text-xs">
                    <span className="font-mono text-slate-300">
                      {backfillJob.processed_rows} / {backfillJob.total_rows} rows (cursor={backfillJob.cursor_seq}) · {backfillJob.duration_ms.toFixed(1)} ms
                    </span>
                    <span className="font-mono font-semibold text-cyan-300">{bfPct}%</span>
                  </div>
                  <div className="h-3 overflow-hidden rounded-full bg-slate-950">
                    <div
                      className={`h-full rounded-full transition-all ${
                        backfillJob.status === 'completed'
                          ? 'bg-emerald-400'
                          : backfillJob.status === 'failed_checksum'
                            ? 'bg-rose-500'
                            : 'bg-cyan-400'
                      }`}
                      style={{ width: `${bfPct}%` }}
                    />
                  </div>
                </div>

                <div className="grid gap-3 md:grid-cols-2">
                  <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-3.5 text-xs">
                    <div className="text-slate-400">Legacy Roll-Up Total / SHA-256</div>
                    <div className="mt-1 font-mono text-base font-semibold text-white">{fmtUSD(backfillJob.legacy_sum_cents)}</div>
                    <div className="font-mono text-[11px] text-slate-400">{backfillJob.legacy_sha256 || '—'}</div>
                  </div>
                  <div className={`rounded-xl border p-3.5 text-xs ${backfillJob.legacy_sha256 && backfillJob.legacy_sha256 === backfillJob.modern_sha256 ? 'border-emerald-500/35 bg-emerald-500/5' : 'border-rose-500/35 bg-rose-500/5'}`}>
                    <div className="text-slate-400">Modern Roll-Up Total / SHA-256</div>
                    <div className="mt-1 font-mono text-base font-semibold text-white">{fmtUSD(backfillJob.modern_sum_cents)}</div>
                    <div className="font-mono text-[11px] text-slate-300">{backfillJob.modern_sha256 || '—'}</div>
                  </div>
                </div>
              </div>
            )}
          </div>

          <div className="overflow-x-auto rounded-2xl border border-slate-800/80 bg-slate-900/60">
            <table className="w-full text-left text-xs">
              <thead className="bg-slate-950 text-[11px] text-slate-400">
                <tr>
                  <th className="px-4 py-2.5">Chunk</th>
                  <th className="px-4 py-2.5">Seq Range</th>
                  <th className="px-4 py-2.5">Mismatches</th>
                  <th className="px-4 py-2.5 text-right">Legacy Sum</th>
                  <th className="px-4 py-2.5 text-right">Modern Sum</th>
                  <th className="px-4 py-2.5">Legacy SHA</th>
                  <th className="px-4 py-2.5">Modern SHA</th>
                  <th className="px-4 py-2.5">Status</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/80 font-mono text-[11px]">
                {backfillChunks.length === 0 && (
                  <tr>
                    <td colSpan={8} className="px-4 py-8 text-center font-sans text-xs text-slate-500">No chunks processed yet.</td>
                  </tr>
                )}
                {backfillChunks.map((ch) => (
                  <tr key={ch.chunk_index}>
                    <td className="px-4 py-2 text-white">#{ch.chunk_index}</td>
                    <td className="px-4 py-2 text-slate-300">{ch.start_seq}–{ch.end_seq}</td>
                    <td className={`px-4 py-2 ${ch.mismatch_count > 0 ? 'text-rose-300' : 'text-emerald-300'}`}>{ch.mismatch_count}</td>
                    <td className="px-4 py-2 text-right text-slate-300">{fmtUSD(ch.legacy_sum_cents)}</td>
                    <td className="px-4 py-2 text-right text-slate-200">{fmtUSD(ch.modern_sum_cents)}</td>
                    <td className="px-4 py-2 text-slate-400">{ch.legacy_checksum}</td>
                    <td className="px-4 py-2 text-slate-400">{ch.modern_checksum}</td>
                    <td className="px-4 py-2">
                      <span className={`rounded px-1.5 py-0.5 text-[10px] uppercase ${ch.status === 'match' ? 'bg-emerald-500/15 text-emerald-300' : 'bg-rose-500/15 text-rose-300'}`}>
                        {ch.status}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* 3b. Dual-Write Reconciliation & Generic Shadow Proxy */}
      {tab === 'dualwrite' && (
        <div className="space-y-5">
          <div className="rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5">
            <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
              <div>
                <h2 className="text-sm font-semibold text-white">Stateful Dual-Write &amp; Ledger Drift Reconciliation</h2>
                <p className="text-xs text-slate-400">
                  Compares <span className="font-mono">legacy_ledger</span> vs <span className="font-mono">modern_ledger</span> with idempotency keys and optimistic version fences.
                </p>
              </div>
              <div className="flex flex-wrap gap-2">
                <button type="button" disabled={busy} onClick={() => void simulateDualWrites(20)} className="cursor-pointer rounded-lg bg-cyan-500 px-3 py-1.5 text-xs font-semibold text-slate-950 hover:bg-cyan-400 disabled:opacity-60">
                  Simulate 20 Writes (Faults)
                </button>
                <button type="button" disabled={busy || !reconcile?.drifted_rows.length} onClick={() => void repairLedgers('legacy_to_modern')} className="cursor-pointer rounded-lg bg-emerald-500/20 px-3 py-1.5 text-xs font-medium text-emerald-200 ring-1 ring-emerald-500/40 hover:bg-emerald-500/30 disabled:opacity-40">
                  Repair → Modern
                </button>
                <button type="button" disabled={busy || !reconcile?.drifted_rows.length} onClick={() => void repairLedgers('modern_to_legacy')} className="cursor-pointer rounded-lg border border-amber-500/40 bg-amber-500/10 px-3 py-1.5 text-xs font-medium text-amber-200 hover:bg-amber-500/20 disabled:opacity-40">
                  Repair → Legacy
                </button>
                <button type="button" disabled={busy} onClick={() => void resetDualWrites()} className="cursor-pointer rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-300">
                  Clear
                </button>
              </div>
            </div>

            {reconcile && (
              <div className="mb-4 grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
                <Kpi label="Legacy Rows" value={String(reconcile.total_legacy)} />
                <Kpi label="Modern Rows" value={String(reconcile.total_modern)} />
                <Kpi label="In Sync" value={String(reconcile.in_sync)} accent="text-emerald-300" />
                <Kpi label="Missing M / L" value={`${reconcile.missing_in_modern} / ${reconcile.missing_in_legacy}`} accent={reconcile.missing_in_modern + reconcile.missing_in_legacy ? 'text-rose-300' : 'text-emerald-300'} />
                <Kpi label="Value / Ver Skew" value={`${reconcile.value_mismatch} / ${reconcile.version_skew}`} accent={reconcile.value_mismatch + reconcile.version_skew ? 'text-amber-300' : 'text-emerald-300'} />
                <Kpi label="Ledger $ Drift" value={fmtUSD(reconcile.total_drift_cents)} accent={reconcile.total_drift_cents ? 'text-amber-300' : 'text-emerald-300'} />
              </div>
            )}

            <div className="overflow-x-auto rounded-xl border border-slate-800">
              <table className="w-full text-left text-xs">
                <thead className="bg-slate-950 text-[11px] text-slate-400">
                  <tr>
                    <th className="px-3 py-2">Idempotency Key</th>
                    <th className="px-3 py-2">Drift Kind</th>
                    <th className="px-3 py-2 text-right">Legacy</th>
                    <th className="px-3 py-2 text-right">Modern</th>
                    <th className="px-3 py-2 text-right">Delta</th>
                    <th className="px-3 py-2 text-right">Action</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80 font-mono text-[11px]">
                  {(!reconcile || reconcile.drifted_rows.length === 0) && (
                    <tr>
                      <td colSpan={6} className="px-3 py-6 text-center font-sans text-xs text-emerald-300">
                        Ledgers are 100% reconciled (0 drifted rows).
                      </td>
                    </tr>
                  )}
                  {(reconcile?.drifted_rows ?? []).map((d) => (
                    <tr key={d.idempotency_key}>
                      <td className="px-3 py-2 text-white">{d.idempotency_key}</td>
                      <td className="px-3 py-2 text-amber-300">{d.kind}</td>
                      <td className="px-3 py-2 text-right text-slate-300">{d.legacy ? `${fmtUSD(d.legacy.amount_cents)} (v${d.legacy.version})` : 'MISSING'}</td>
                      <td className="px-3 py-2 text-right text-slate-300">{d.modern ? `${fmtUSD(d.modern.amount_cents)} (v${d.modern.version})` : 'MISSING'}</td>
                      <td className="px-3 py-2 text-right text-rose-300">{fmtUSD(d.drift_cents)}</td>
                      <td className="px-3 py-2 text-right">
                        <button type="button" disabled={busy} onClick={() => void repairLedgers('legacy_to_modern', [d.idempotency_key])} className="cursor-pointer rounded border border-emerald-500/35 px-2 py-0.5 text-[10px] text-emerald-300 hover:bg-emerald-500/15">
                          Fix
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>

          <div className="rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5 space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h2 className="text-sm font-semibold text-white">Generic HTTP Shadow Proxy (<span className="font-mono">/proxy/*</span>)</h2>
                <p className="text-xs text-slate-400">
                  Mode: <span className="font-mono text-cyan-300">{proxyMode}</span>. Uses exact-number generic JSON diffing + <span className="font-mono">X-Shadow-Ignore-Paths</span> header.
                </p>
              </div>
              <button type="button" disabled={busy} onClick={() => void runGenericProxyTest()} className="cursor-pointer rounded-lg border border-cyan-500/40 bg-cyan-500/10 px-3 py-1.5 text-xs font-medium text-cyan-200 hover:bg-cyan-500/20 disabled:opacity-60">
                Test POST /proxy/v1/orders
              </button>
            </div>
            <div className="overflow-x-auto rounded-xl border border-slate-800">
              <table className="w-full text-left text-xs">
                <thead className="bg-slate-950 text-[11px] text-slate-400">
                  <tr>
                    <th className="px-3 py-2">Time</th>
                    <th className="px-3 py-2">Endpoint</th>
                    <th className="px-3 py-2">Statuses</th>
                    <th className="px-3 py-2">Result</th>
                    <th className="px-3 py-2 text-right">Latency (L / M)</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80 font-mono text-[11px]">
                  {proxyLogs.length === 0 && (
                    <tr>
                      <td colSpan={5} className="px-3 py-5 text-center font-sans text-xs text-slate-500">
                        Click <strong>Test POST /proxy/v1/orders</strong> or curl <span className="font-mono">/proxy/*</span> to inspect generic REST diffs.
                      </td>
                    </tr>
                  )}
                  {proxyLogs.map((g) => (
                    <tr key={g.id}>
                      <td className="px-3 py-2 text-slate-400 whitespace-nowrap">{fmtTime(g.created_at)}</td>
                      <td className="px-3 py-2 text-white">{g.method} {g.path}</td>
                      <td className="px-3 py-2 text-slate-300">{g.status_legacy} / {g.status_modern}</td>
                      <td className="px-3 py-2">{g.matched ? <span className="text-emerald-300">MATCH</span> : <span className="text-amber-300">{g.diff_count} diff(s)</span>}</td>
                      <td className="px-3 py-2 text-right text-slate-400">{g.latency_legacy_ms.toFixed(2)} / {g.latency_modern_ms.toFixed(2)} ms</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      )}

      {/* 4. Equivalence Rules */}
      {tab === 'rules' && (
        <div className="max-w-3xl space-y-4 rounded-2xl border border-slate-800/80 bg-slate-900/60 p-6">
          <h2 className="text-sm font-semibold text-white">Equivalence Comparator &amp; Canary SLA Policy</h2>
          <div className="grid gap-4 sm:grid-cols-2 text-xs">
            <label className="space-y-1 sm:col-span-2">
              <span className="text-slate-300">Ignored JSONPaths (comma-separated)</span>
              <input
                value={ignorePathsText}
                onChange={(e) => setIgnorePathsText(e.target.value)}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="space-y-1 sm:col-span-2">
              <span className="text-slate-300">Unordered Array Paths</span>
              <input
                value={unorderedText}
                onChange={(e) => setUnorderedText(e.target.value)}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="space-y-1">
              <span className="text-slate-300">Numeric Tolerance (cents)</span>
              <input
                type="number"
                min={0}
                value={toleranceCents}
                onChange={(e) => setToleranceCents(Number(e.target.value))}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="space-y-1">
              <span className="text-slate-300">Max Mismatch SLA (%)</span>
              <input
                type="number"
                step={0.5}
                min={0}
                max={100}
                value={slaPct}
                onChange={(e) => setSlaPct(Number(e.target.value))}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="space-y-1">
              <span className="text-slate-300">Max Error Rate SLA (%)</span>
              <input
                type="number"
                step={0.5}
                min={0}
                max={100}
                value={errorSlaPct}
                onChange={(e) => setErrorSlaPct(Number(e.target.value))}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="space-y-1">
              <span className="text-slate-300">Max p95 Latency Ratio (×)</span>
              <input
                type="number"
                step={0.5}
                min={1}
                max={20}
                value={maxP95Ratio}
                onChange={(e) => setMaxP95Ratio(Number(e.target.value))}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="space-y-1">
              <span className="text-slate-300">Circuit Breaker Window (txns)</span>
              <input
                type="number"
                min={5}
                max={500}
                value={breakerWindow}
                onChange={(e) => setBreakerWindow(Number(e.target.value))}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="space-y-1">
              <span className="text-slate-300">Shadow Sample Rate (%)</span>
              <input
                type="number"
                min={1}
                max={100}
                value={sampleRatePct}
                onChange={(e) => setSampleRatePct(Number(e.target.value))}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="flex cursor-pointer items-center justify-between rounded-xl border border-slate-800 bg-slate-950/70 px-3.5 py-2.5 sm:col-span-2">
              <span className="text-slate-200">Treat <span className="font-mono">null</span> equal to empty string <span className="font-mono">&quot;&quot;</span></span>
              <input type="checkbox" checked={nullEqEmpty} onChange={(e) => setNullEqEmpty(e.target.checked)} className="h-4 w-4 accent-cyan-400" />
            </label>
          </div>
          <div className="flex flex-wrap gap-2">
            <button
              type="button"
              disabled={busy}
              onClick={() => void saveRules()}
              className="cursor-pointer rounded-lg bg-cyan-500 px-4 py-2 text-xs font-semibold text-slate-950 hover:bg-cyan-400"
            >
              Save Rules &amp; SLA
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => void runCalibration()}
              className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-amber-500/40 bg-amber-500/10 px-4 py-2 text-xs font-medium text-amber-200 hover:bg-amber-500/20 disabled:opacity-60"
            >
              <Sparkles className="h-3.5 w-3.5" />
              Run Diffy A/A Calibration
            </button>
          </div>
          {calibration && (
            <div className="rounded-xl border border-amber-500/35 bg-amber-500/5 p-4 text-xs space-y-2">
              <div className="flex items-center justify-between">
                <span className="font-semibold text-amber-200">
                  Diffy Baseline Report ({calibration.pairs_checked} primary-vs-primary pairs)
                </span>
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void applyCalibration()}
                  className="cursor-pointer rounded bg-amber-400 px-2.5 py-1 text-[11px] font-semibold text-slate-950 hover:bg-amber-300"
                >
                  Apply Suggested Rules
                </button>
              </div>
              <div className="font-mono text-[11px] text-slate-300">
                <div>ignore_paths: {calibration.suggested_ignore_paths.join(', ') || 'none'}</div>
                <div>unordered_array_paths: {calibration.suggested_unordered_paths.join(', ') || 'none'}</div>
              </div>
            </div>
          )}
        </div>
      )}

      {/* 5. Audit Log */}
      {tab === 'audit' && (
        <div className="space-y-5">
          {/* Signed Alert Webhooks */}
          <div className="space-y-3 rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h2 className="text-sm font-semibold text-white">Signed Incident Alert Webhooks (HMAC-SHA256)</h2>
              <span className="rounded-lg border border-slate-800 bg-slate-950 px-2.5 py-1 font-mono text-[10px] text-slate-400">
                target: {webhookTarget || 'internal://alert-sink'}
              </span>
            </div>
            <div className="overflow-x-auto rounded-xl border border-slate-800">
              <table className="w-full text-left text-xs">
                <thead className="bg-slate-950 text-[11px] text-slate-400">
                  <tr>
                    <th className="px-3 py-2">Time</th>
                    <th className="px-3 py-2">Event</th>
                    <th className="px-3 py-2">Status</th>
                    <th className="px-3 py-2">Signature</th>
                    <th className="px-3 py-2">Target</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80 font-mono text-[11px]">
                  {webhooks.length === 0 && (
                    <tr>
                      <td colSpan={5} className="px-3 py-4 text-center font-sans text-xs text-slate-500">
                        Advance a cutover stage, roll back, or trip the circuit breaker to emit signed webhook alerts.
                      </td>
                    </tr>
                  )}
                  {webhooks.map((w) => (
                    <tr key={w.id}>
                      <td className="px-3 py-2 text-slate-400 whitespace-nowrap">{fmtTime(w.created_at)}</td>
                      <td className="px-3 py-2 text-cyan-300">{w.event_type}</td>
                      <td className="px-3 py-2">
                        <span className={`rounded-full px-2 py-0.5 text-[10px] ${w.status === 'delivered' ? 'bg-emerald-500/15 text-emerald-300' : 'bg-rose-500/20 text-rose-300'}`}>
                          {w.status} ({w.attempts}x)
                        </span>
                      </td>
                      <td className="px-3 py-2 text-slate-300">{w.signature_sha256.slice(0, 22)}…</td>
                      <td className="px-3 py-2 text-slate-400">{w.target_url}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>

          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold text-white">Immutable Migration &amp; Cutover Audit Ledger</h2>
            <button
              type="button"
              onClick={() => void apiDownload('/api/export/audit.csv', 'migration_audit.csv')}
              className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
            >
              <Download className="h-3.5 w-3.5" />
              Export CSV
            </button>
          </div>
          <div className="overflow-x-auto rounded-2xl border border-slate-800/80 bg-slate-900/60">
            <table className="w-full text-left text-xs">
              <thead className="bg-slate-950 text-[11px] text-slate-400">
                <tr>
                  <th className="px-4 py-2.5">Time</th>
                  <th className="px-4 py-2.5">Event</th>
                  <th className="px-4 py-2.5">Actor</th>
                  <th className="px-4 py-2.5">Transition</th>
                  <th className="px-4 py-2.5">Note</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/80 text-[11px]">
                {audit.map((a) => (
                  <tr key={a.id}>
                    <td className="whitespace-nowrap px-4 py-2.5 text-slate-400">{fmtTime(a.created_at)}</td>
                    <td className="px-4 py-2.5 font-mono text-cyan-300">{a.event_type}</td>
                    <td className="px-4 py-2.5 text-slate-200">{a.actor}</td>
                    <td className="px-4 py-2.5 font-mono text-slate-300">{a.from_state || '—'} → {a.to_state || '—'}</td>
                    <td className="max-w-md truncate px-4 py-2.5 text-slate-300">{a.note}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* 6. Metrics, Cohort Analytics & Proxy API */}
      {tab === 'metrics' && (
        <div className="space-y-5">
          {analytics && (
            <div className="grid gap-5 lg:grid-cols-12">
              <div className="space-y-3 rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5 lg:col-span-5">
                <h2 className="text-sm font-semibold text-white">Latency Parity (Legacy vs Modern)</h2>
                <div className="grid grid-cols-3 gap-2 text-center font-mono text-xs">
                  <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-2.5">
                    <div className="text-[10px] text-slate-400">p50</div>
                    <div className="mt-1 text-slate-300">L {analytics.latency.legacy_p50_ms}ms</div>
                    <div className="text-cyan-300">M {analytics.latency.modern_p50_ms}ms</div>
                  </div>
                  <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-2.5">
                    <div className="text-[10px] text-slate-400">p95</div>
                    <div className="mt-1 text-slate-300">L {analytics.latency.legacy_p95_ms}ms</div>
                    <div className="text-cyan-300">M {analytics.latency.modern_p95_ms}ms</div>
                  </div>
                  <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-2.5">
                    <div className="text-[10px] text-slate-400">p99</div>
                    <div className="mt-1 text-slate-300">L {analytics.latency.legacy_p99_ms}ms</div>
                    <div className="text-cyan-300">M {analytics.latency.modern_p99_ms}ms</div>
                  </div>
                </div>
                <div className="flex justify-between text-[11px] text-slate-400">
                  <span>p95 Ratio: <span className="font-mono text-white">{analytics.latency.p95_ratio}×</span></span>
                  <span>Modern Error Rate: <span className={`font-mono ${analytics.latency.error_pct > 0 ? 'text-rose-300' : 'text-emerald-300'}`}>{analytics.latency.error_pct}%</span></span>
                </div>
                {analytics.series && analytics.series.length > 0 && (
                  <div className="space-y-1.5 pt-2">
                    <div className="text-[11px] text-slate-400">Chronological Parity Rate Trend</div>
                    <div className="flex h-20 items-end gap-1 rounded-xl border border-slate-800 bg-slate-950 p-2">
                      {analytics.series.map((pt, i) => (
                        <div key={i} title={`${pt.label}: ${pt.match_rate_pct}% match (${fmtUSD(pt.drift_cents)} drift)`} className="flex flex-1 flex-col items-center justify-end h-full">
                          <div
                            className={`w-full rounded-t ${pt.match_rate_pct >= 95 ? 'bg-emerald-400' : pt.match_rate_pct >= 60 ? 'bg-cyan-400' : 'bg-amber-400'}`}
                            style={{ height: `${Math.max(8, pt.match_rate_pct)}%` }}
                          />
                        </div>
                      ))}
                    </div>
                  </div>
                )}
              </div>

              <div className="space-y-3 rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5 lg:col-span-7">
                <h2 className="text-sm font-semibold text-white">Cohort Drift Breakdown (Region &amp; Currency)</h2>
                <div className="grid gap-4 sm:grid-cols-2">
                  <div>
                    <div className="mb-1.5 text-[11px] text-slate-400">By Region</div>
                    <div className="space-y-1.5 text-xs">
                      {analytics.by_region.map((c) => (
                        <div key={c.key} className="rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2">
                          <div className="flex justify-between font-mono text-[11px]">
                            <span className="text-white">{c.key}</span>
                            <span className="text-amber-300">{fmtUSD(c.drift_cents)}</span>
                          </div>
                          <div className="text-[10px] text-slate-400">{c.match_rate_pct}% match · {c.mismatched}/{c.total} diff</div>
                        </div>
                      ))}
                    </div>
                  </div>
                  <div>
                    <div className="mb-1.5 text-[11px] text-slate-400">By Currency</div>
                    <div className="space-y-1.5 text-xs">
                      {analytics.by_currency.map((c) => (
                        <div key={c.key} className="rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2">
                          <div className="flex justify-between font-mono text-[11px]">
                            <span className="text-white">{c.key}</span>
                            <span className="text-amber-300">{fmtUSD(c.drift_cents)}</span>
                          </div>
                          <div className="text-[10px] text-slate-400">{c.match_rate_pct}% match · {c.mismatched}/{c.total} diff</div>
                        </div>
                      ))}
                    </div>
                  </div>
                </div>
              </div>
            </div>
          )}

          <div className="grid gap-5 lg:grid-cols-2">
          <div className="space-y-3 rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5">
            <h2 className="text-sm font-semibold text-white">Live Prometheus Exposition (<span className="font-mono">/metrics</span>)</h2>
            <pre className="max-h-[460px] overflow-auto rounded-xl border border-slate-800 bg-slate-950 p-3 font-mono text-[10px] text-emerald-200">
              {promText || 'Loading metrics…'}
            </pre>
          </div>
          <div className="space-y-3 rounded-2xl border border-slate-800/80 bg-slate-900/60 p-5 text-xs text-slate-300">
            <h2 className="text-sm font-semibold text-white">Live Shadow Proxy Endpoint</h2>
            <p>Send real billing quote requests through <span className="font-mono text-cyan-300">POST /v1/billing/quote</span>. Set <span className="font-mono">LEGACY_UPSTREAM_URL</span> and <span className="font-mono">MODERN_UPSTREAM_URL</span> to proxy external HTTP microservices.</p>
            <pre className="overflow-auto rounded-xl border border-slate-800 bg-slate-950 p-3 font-mono text-[10px] text-slate-200">{`curl -X POST ${window.location.origin}/v1/billing/quote \\
  -H "Content-Type: application/json" \\
  -d '{
    "customer_id": "cust-enterprise-42",
    "region": "EU-CENTRAL",
    "timezone": "Europe/Berlin",
    "currency": "EUR",
    "fx_rate_micros": 1084327,
    "promo_codes": ["LAUNCH10", "VIP15"],
    "lines": [
      {"sku": "SEAT-ENT", "quantity": 3, "unit_price_cents": 4950, "tax_rate_bps": 1900}
    ]
  }'`}</pre>
            <p className="text-[11px] text-slate-400">Response header <span className="font-mono">X-Served-By-Engine</span> reveals whether <span className="font-mono">legacy</span> or <span className="font-mono">modern</span> served the primary response while the alternate ran asynchronously.</p>
          </div>
          </div>
        </div>
      )}
    </div>
  );
}

function Kpi({ label, value, sub, accent }: { label: string; value: string; sub?: string; accent?: string }) {
  return (
    <div className="rounded-xl border border-slate-800/80 bg-slate-900/60 p-3.5">
      <div className="text-[11px] font-medium text-slate-400">{label}</div>
      <div className={`mt-1 text-lg font-semibold tracking-tight ${accent || 'text-white'}`}>{value}</div>
      {sub && <div className="mt-0.5 text-[10px] text-slate-500">{sub}</div>}
    </div>
  );
}
