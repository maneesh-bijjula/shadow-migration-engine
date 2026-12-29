# Zero-Downtime Customer Migration Runbook (FDE Playbook)

A field-tested sequence for migrating live enterprise workloads off brittle legacy services without downtime or silent billing drift.

## Phase 1 — Discovery & Dual-Run Baseline
1. Identify the primary business invariants (exact integer minor-unit totals, FX conversion, timezone cutoffs, promo stacking, null contracts).
2. Configure `LEGACY_UPSTREAM_URL` and `MODERN_UPSTREAM_URL` (or run the built-in reference billing engines) behind `POST /v1/billing/quote`.
3. Stay in **`shadow` (`0%` live modern traffic)** with `sample_rate_pct = 100` until at least 1,000+ representative transactions execute across peak boundaries (midnight UTC, multi-currency FX, stacked promos, missing optional fields).

## Phase 2 — Equivalence Calibration & Root-Cause Clustering
1. Ignore non-deterministic fields (`$.computed_at`, `$.engine_version`, `$.request_id`) and mark order-independent arrays (`$.tax_lines`).
2. Review top clusters ranked by **total `$` drift × occurrence count** — never chase one-off logs when 4 signatures explain 98% of discrepancies.
3. For each cluster, either:
   - Fix the Modern engine parity flag/implementation and run **Replay / Re-verify All Open** (`POST /api/clusters/reevaluate`) to auto-resolve fixed signatures without clearing history,
   - Formally record an **Accepted Drift** sign-off with Finance/Legal (e.g., intentionally moving to banker's rounding), and
   - Export the generated Go regression test into CI so fixed parity never regresses.

## Phase 3 — Checksummed Historical Backfill
1. Execute chunked backfill (`chunk_size = 100` to `500`) in ascending cursor order.
2. Verify resumability after an injected pause/restart — processed cursors never re-apply completed chunks.
3. Require **both** exact integer sum parity (`legacy_sum_cents == modern_sum_cents`) **and** matching full-ledger SHA-256 digests (`legacy_sha256 == modern_sha256`).

## Phase 4 — Canary Ramp & Circuit-Breaker Governance
1. **`shadow → canary_5`:** Sticky FNV-1a consistent hashing pins 5% of `customer_id` traffic to Modern while Legacy shadows. Requires recent mismatch rate `<= SLA`.
2. **`canary_5 → canary_25`:** Requires completed zero-drift historical backfill checksum.
3. **`canary_25 → full_100`:** Requires zero `open` mismatch clusters.
4. **Automatic Triple-SLA Rollback:** If the sliding window breaches `max_error_rate_pct`, `max_mismatch_rate_pct`, or `max_p95_ratio` (with a `50 ms` floor to ignore sub-millisecond GC jitter), the circuit breaker atomically snaps traffic to `shadow` (`0%` Modern), records `circuit_breaker_trip` in the immutable audit ledger, and dispatches an HMAC-SHA256 signed alert webhook.

## Phase 5 — Reverse Shadow, Dual-Write Repair & Decommission
1. Advance to **`reverse_shadow`** only after the **95% Wilson score confidence upper bound** falls below `max_mismatch_rate_pct` (e.g., `~189` clean transactions for `2.0%` SLA at `k = 0`).
2. Keep Legacy shadowing in reverse at `100%` modern serving for one full billing cycle (30 days), repairing any state drift in the `modern_to_legacy` direction (`POST /api/dualwrite/repair`) so instant fallback stays lossless until legacy decommission.
