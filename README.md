# Shadow Migration Engine

A production zero-downtime legacy-to-modern migration platform inspired by GitHub Scientist, Stripe's dual-execution billing migrations, and checksummed ETL cutovers. Built with **Go (stdlib `net/http`, `pgx/v5`, pure-Go SQLite WAL)**, **PostgreSQL 16**, **React 19 / TypeScript / Tailwind CSS**, and **Docker Compose**.

**[Open Live Demo →](https://shadow-migration-engine.onrender.com)**

![Shadow Migration Engine control plane showing live shadow comparisons, parity match rate, dollar drift, canary safety gates, and parity compatibility flags](docs/screenshots/console.png)

Routes live traffic through a non-blocking **Shadow Proxy** (plus generic **`/proxy/*`** REST passthrough), runs **Diffy-style A/A noise calibration**, compares responses with a canonical **Equivalence Diff Engine**, tracks **latency (`p50`/`p95`/`p99`) and error parity** across regional and currency cohorts, clusters mismatches by dollar drift, executes **resumable chunked backfills** with SHA-256 checksums, reconciles and repairs **stateful dual-write ledgers**, enforces **ring-based cohort canaries** + **Wilson 95% CI statistical gates** + **`reverse_shadow` decommission** with a **triple-SLA circuit breaker**, dispatches **HMAC-SHA256 signed webhooks**, **replays captured clusters**, and exports runnable **Go regression tests**.

## Architecture

```mermaid
flowchart TD
    Client["Live Client Traffic · /v1/billing/quote & /proxy/*"] --> Proxy["Cutover Router & Shadow Tee · Rings + FNV-1a Sticky Buckets"]
    Proxy --> Legacy["Legacy Engine v1 · Rounding, UTC & Promo Quirks"]
    Proxy --> Modern["Modern Engine v2 · Configurable Parity Flags"]
    Proxy -- Async Non-Blocking Worker Pool --> Diff["Canonical Diff Engine · Typed Fast Path & Generic JSON"]
    Legacy -- A/A Baseline Pairs --> Diffy["Diffy Noise Calibration · Auto-Discover Volatile Paths"]
    Diff --> Cluster["Root-Cause Clustering · SHA-256 Signatures & $ Drift"]
    Cluster --> Store["Durable Store · PostgreSQL 16 / SQLite WAL (v3 Schema)"]
    DualWrite["Stateful Dual-Write Ledger · Idempotency, Skew & Repair"] --> Store
    Backfill["Resumable Chunked Backfill · Sum-Cents & SHA-256 Checksum"] --> Store
    Store --> Gate["5-Stage Gate · Shadow → 5% → 25% → 100% → Reverse Shadow (95% CI)"]
    Gate -- Triple-SLA Auto-Rollback --> Proxy
    Gate -- HMAC-SHA256 Signed Alert --> Webhook["Webhook Dispatcher · webhook_deliveries"]
    Store --> Replay["Cluster Replay & Re-Evaluation · Verify Fixes in Place"]
    Store --> Analytics["Cohort & Latency Analytics · Region, Currency & p50/p95/p99"]
    Store --> TestGen["Go Regression Test Generator · Table-Driven Fixtures"]
    Store --> UI["Operations Console · Dual-Write, Rings, Calibration & /metrics"]
```

## Key Engineering Highlights

- **Non-Blocking Async Shadow Proxy (`internal/proxy/router.go`):** Serves primary responses immediately while teeing the alternate engine on a bounded worker pool with configurable sampling, per-task timeouts, backpressure drop counters (`migration_shadow_dropped_total`), and graceful `SIGTERM` draining. Supports both built-in deterministic billing engines and external HTTP upstreams (`LEGACY_UPSTREAM_URL` / `MODERN_UPSTREAM_URL`). Records modern primary-serving upstream errors instead of letting canary failures pass silently.
- **Authentic Dual-Execution Reference Engines (`internal/engines/`):** Contrasts a legacy billing engine carrying realistic production quirks against a modern minor-unit engine with 6 live-toggleable parity compatibility flags:
  - Round-half-up vs. banker's rounding (half-to-even)
  - UTC vs. customer-local timezone promo expiration cutoffs
  - `null` vs. empty-string discount coercion
  - Multiplicative stacked promos vs. single-best promo cap
  - Sub-cent FX conversion truncation vs. rounding
  - Per-line vs. weighted aggregate tax rounding
- **Canonical Equivalence Diff & Clustering (`internal/diff/engine.go`):** Recursive JSON comparison supporting ignored JSONPaths, minor-unit numeric tolerance, `treat_null_equal_empty`, and order-independent array matching. Masks PII (`customer_email`, `tax_id`) before storage and collapses diverging payloads into deterministic SHA-256 root-cause signatures sorted by dollar drift.
- **Resumable Chunked Historical Backfill (`internal/backfill/worker.go`):** Streams 1,000 seeded billing records in cursor-ordered chunks with pause/resume durability, verifying **both** exact integer-cent sums (`legacy_sum_cents == modern_sum_cents`) and roll-up SHA-256 checksums. Mutex-guarded run and reset operations return `409 Conflict` on concurrent access.
- **Server-Enforced Canary Gates & Triple-SLA Circuit Breaker (`internal/server/server.go`, `internal/proxy/router.go`):** Uses FNV-1a consistent hashing on `customer_id` for sticky `canary_5` and `canary_25` routing. Blocks promotion (`409 Conflict`) when parity SLA, backfill checksums, or open clusters fail — and automatically snaps traffic back to `shadow` (`0%` modern) if the sliding window breaches any of three configurable SLAs:
  - **Modern error rate (`max_error_rate_pct`):** catches upstream timeouts/HTTP 5xx in both shadow and primary canary traffic.
  - **Mismatch rate (`max_mismatch_rate_pct`):** catches payload or minor-unit pricing regressions.
  - **p95 latency ratio (`max_p95_ratio`):** catches performance regressions (`modern p95 > 50 ms` and `modern p95 / max(legacy p95, 1 ms) > max_p95_ratio`), even on `100%` matching payloads.
- **Cluster Replay & Fix Verification (`POST /api/clusters/{sig}/replay`, `POST /api/clusters/reevaluate`):** Re-executes stored redacted fixtures against the active modern candidate (built-in engine or `MODERN_UPSTREAM_URL`), auto-resolving fixed clusters in place without wiping the shadow audit ledger.
- **HMAC-SHA256 Signed Incident Webhooks (`internal/notify/webhook.go`, `GET /api/webhooks`):** Dispatches signed lifecycle alerts (`circuit_breaker_trip`, `cutover_advance`, `manual_rollback`, `backfill_failed_checksum`) with `X-Migration-Signature: sha256=...`, `X-Migration-Timestamp`, and `X-Event-Type`, 2-attempt retry, and durable delivery logs in `webhook_deliveries`. Uses `internal://alert-sink` when `ALERT_WEBHOOK_URL` is unset, and warns on startup if the default secret is active with an external target.
- **Latency, Error & Cohort Drift Analytics (`GET /api/analytics`):** Computes `p50`/`p95`/`p99` legacy vs. modern latency, `p95_ratio`, modern upstream error rate, per-region and per-currency drift breakdowns, and a 12-bucket chronological parity trend rendered in the console.
- **Verified Go Test Export (`internal/testgen/generator.go`):** One-click preview, copy, or `.go` download of a runnable regression test (`TestParity_*`) from any discovered cluster's redacted request and legacy snapshot.
- **Stateful Dual-Write & Drift Reconciliation (`internal/dualwrite/reconciler.go`, `internal/store/v3_store.go`):** Models `legacy_ledger` vs. `modern_ledger` mutations with idempotency keys and optimistic version fences. Fault modes (`drop_modern`, `amount_skew_modern`, `stale_version_modern`, `orphan_modern`) reproduce real partial-write skew; full dialect-independent reconciliation classifies missing rows, value drift, and version skew, with one-click forward (`legacy_to_modern`) or reverse-shadow (`modern_to_legacy`) idempotent repair and webhook notification.
- **Ring-Based Cohort Canaries (`internal/proxy/router.go`):** Enforces deterministic routing precedence: `breaker_tripped` → `shadow` → **denylist** (VIP holdback pinned to legacy) → **allowlist** (internal/beta pinned to modern) → `full_100` / `reverse_shadow` → **region ring** filter → FNV-1a `%` sticky bucket. Includes live **Route Decision Preview** (`GET /api/cutover/route`).
- **Reverse-Shadow Decommission & Wilson 95% CI Gate (`internal/store/store.go`, `internal/server/server.go`):** Completes the full 5-stage migration lifecycle (`shadow → canary_5 → canary_25 → full_100 → reverse_shadow`). Computes the one-sided **95% Wilson score confidence upper bound** and recommended clean sample size (`n ≈ 189` for `2.0%` SLA at `k = 0`) and blocks `reverse_shadow` until statistically proven.
- **Generic HTTP Shadow Proxy (`/proxy/*`, `internal/diff/generic.go`):** Mirrors arbitrary REST endpoints (`GET`/`POST`/`PUT`/`DELETE`) to `GENERIC_LEGACY_URL` / `GENERIC_MODERN_URL` (or built-in demo handlers), strips hop-by-hop headers, honors `X-Shadow-Ignore-Paths`, diffs with exact `json.Number` precision, and persists every comparison in `generic_shadow_logs`.
- **Diffy-Style Automated Noise Cancellation (`POST /api/calibration/run`, `POST /api/calibration/apply`):** Calls the primary/legacy engine twice (A/A baseline pairs) to automatically discover volatile fields (`computed_at`, `request_id`) and reordered arrays (`tax_lines`) for one-click merge into `ignore_paths` / `unordered_array_paths`.
- **Dual Storage, `v1 → v2 → v3` Migrations & Hardening (`internal/store/`, `internal/metrics/`):** Versioned transactional SQL migrations (`v1` control plane, `v2_latency_error_cohort_and_webhooks`, `v3_rings_dualwrite_and_generic_proxy`) on both **PostgreSQL 16** (verified in CI) and pure-Go **SQLite WAL**, fixed-width UTC nanosecond timestamps for exact lexicographical ordering, Prometheus metrics at `GET /metrics`, structured JSON `slog` logs with `X-Request-Id`, CSV formula-injection neutralization, optional `ADMIN_API_KEY`, Alpine `tzdata`, and a non-root container.
- **Migration Playbook:** See [docs/MIGRATION_RUNBOOK.md](docs/MIGRATION_RUNBOOK.md) for the end-to-end discovery, calibration, backfill, canary, and reverse-shadow decommission process.

## Core API Surface

| Endpoint | Purpose |
| --- | --- |
| `POST /v1/billing/quote` · `/proxy/*` | Billing shadow proxy (`X-Served-By-Engine`) & generic REST shadow passthrough |
| `PUT /api/cutover/rings` · `GET /api/cutover/route` | Allowlist, denylist, region rings & live routing decision preview |
| `GET /api/dualwrite/reconcile` · `POST /api/dualwrite/simulate` · `repair` | Dual-write fault simulation, drift scanner, and bidirectional repair |
| `POST /api/calibration/run` · `POST /api/calibration/apply` | Diffy-style A/A noise discovery and one-click rule application |
| `GET /api/overview` · `GET /api/clusters` | Control-plane state, Wilson 95% CI, gate blockers, and root-cause clusters |
| `POST /api/clusters/{sig}/replay` · `POST /api/clusters/reevaluate` | Replay stored fixtures against active modern engine/flags |
| `GET /api/clusters/{sig}/test` | Export runnable table-driven Go regression test |
| `GET /api/analytics` | `p50`/`p95`/`p99` latency, error rate, region/currency drift, and parity trend |
| `GET /api/webhooks` · `GET /api/proxy/logs` | HMAC-SHA256 alert deliveries & generic REST shadow proxy logs |
| `PUT /api/parity` · `PUT /api/rules` | Toggle parity flags and configure diff + triple-SLA breaker thresholds |
| `POST /api/backfill/run` · `POST /api/backfill/reset` | Resumable chunked historical backfill with sum-cents + SHA-256 verification |
| `POST /api/cutover/advance` · `POST /api/cutover/rollback` | Server-gated 5-stage promotion (`reverse_shadow` incl.) and emergency rollback |
| `GET /metrics` · `GET /healthz` · `GET /api/export/audit.csv` | Prometheus metrics, readiness probe (`version: 3.0.0`), and safe CSV export |

## Measured Performance & Verification

Measured locally on Apple M3 (`darwin/arm64`, Go 1.27.5):

| Metric | Result |
| --- | ---: |
| `BenchmarkCompareResponses` (typed fast path, canonical diff + clustering) | **`686.8 ns/op`** (**`21.0×`** faster vs generic JSON; `1,479 B/op`, `25 allocs/op`, `~1.45M diffs/s`) |
| `BenchmarkCompareResponses_GenericJSON` (arbitrary JSON + exact `json.Number` precision) | **`15,331 ns/op`** (`13,043 B/op`, `248 allocs/op`) |
| `go vet` & `go test -race ./...` | All tests passing (`0` race conditions, incl. concurrent batch requests) |
| Full E2E lifecycle (`shadow → parity → resumable backfill 400→1000 → canary_5 → canary_25 → full_100 → mismatch breaker`) | **`0.45 s`** |
| Cluster replay & re-evaluation (`TestClusterReplayAndReevaluateAutoFixes`) | **`0.26 s`** (all open clusters auto-resolved in place) |
| Latency SLA breaker + HMAC webhook (`TestLatencySpikeTripsBreakerAndEmitsSignedWebhook`) | **`2.02 s`** (`100%` match, `p95=81.0 ms`, `81.0× > 3.0×`, `sha256=` recorded) |
| Primary modern error-rate SLA breaker (`TestErrorRateSLATripsBreakerWhenModernIsPrimary`) | **`0.25 s`** (`5.0%` error rate trips breaker from `canary_5`) |
| Dual-write reconciliation & repair (`TestDualWriteReconciliationAndRepairLifecycle`) | **`0.19 s`** (`drop`, `skew`, `stale_version`, `orphan` → `0` drift) |
| Diffy calibration & generic `/proxy/*` (`TestDiffyCalibrationAndGenericShadowProxy`) | **`0.14 s`** (volatile paths auto-detected & applied) |
| Reverse-shadow Wilson 95% CI gate (`TestReverseShadowStatisticalGate`) | **`0.53 s`** (blocks `n=30`, unlocks `n=200` clean txns) |
| PostgreSQL 16 integration (`TestPostgresIntegration`, incl. `v1 → v2 → v3` migration) | Verified in GitHub Actions CI (`postgres:16-alpine`) |

## Run with Docker Compose (PostgreSQL 16)

```bash
git clone https://github.com/maneesh-bijjula/shadow-migration-engine.git
cd shadow-migration-engine
docker compose up --build
```

Open http://localhost:8080 for the operations console.

## Verification

```bash
go vet ./... && go test -race -v ./...
go test -run=^$ -bench=. -benchmem ./internal/diff
cd web && npm ci && npm run typecheck && npm run build
```

## License

MIT — see [LICENSE](LICENSE).
