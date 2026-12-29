# Architecture Decision Records (ADRs)

Concise records explaining *why* key engineering tradeoffs were made in **Shadow Migration Engine**.

## ADR-001: Bounded Drop Queue Instead of Unbounded Goroutines
- **Decision:** Tee shadow comparisons onto a fixed buffered channel (`SHADOW_QUEUE_SIZE`) drained by `SHADOW_WORKERS` workers; non-blocking `select/default` increments `migration_shadow_dropped_total` when full.
- **Why:** If the candidate engine stalls (e.g., `150 ms` per request), spawning unbounded goroutines exhausts memory/FDs and leaks latency onto the primary path. In the multi-service load test, `150 ms` modern stalls yielded **`1.53 ms` p95** primary latency and **`0` client errors** with `776` cleanly shed shadow tasks.

## ADR-002: Integer Minor Units + `json.Number` Over `float64`
- **Decision:** Represent all currency amounts, FX rates (micros), and tax rates (basis points) as `int64`, and decode arbitrary JSON diffs with `dec.UseNumber()`.
- **Why:** IEEE 754 `float64` silently corrupts integers above `2^53` and introduces binary rounding artifacts (`0.1 + 0.2 != 0.3`). Financial migration diffs require exact single-cent fidelity.

## ADR-003: Typed Fast Path (`21.0×` Faster) + Generic Canonical Fallback
- **Decision:** Compare `QuoteResponse` structs directly with zero reflection when default rules apply; fall back automatically to recursive `GenericJSON` comparison for custom `ignore_paths` or `/proxy/*`.
- **Why:** Keeps hot-path comparison at **`686.8 ns/op` (`~1.45M diffs/s`)** while preserving full domain-agnostic flexibility for arbitrary REST endpoints.

## ADR-004: FNV-1a Sticky Bucketing + Explicit Ring Precedence
- **Decision:** Evaluate routing in fixed order: `breaker_tripped` → `shadow` → `denylist` → `allowlist` → `full_100` / `reverse_shadow` → `region_ring` → FNV-1a(`customer_id`) `% 100`.
- **Why:** Random per-request sampling causes customers to flip-flop between rounding behaviors mid-session. Sticky hashing + VIP holdback/dogfood allowlists mirror real enterprise rollout rings.

## ADR-005: Wilson 95% CI Gate for `reverse_shadow` & Triple-SLA Breaker
- **Decision:** Enforce a flat `n >= 20` minimum for early canaries, but gate `reverse_shadow` on the one-sided **95% Wilson score confidence upper bound** falling below `max_mismatch_rate_pct` (`~189` clean txns for `2.0%` SLA at `k = 0`). Pair with a sliding triple-SLA breaker (error rate, mismatch rate, and p95 latency ratio with a `50 ms` floor).
- **Why:** `0/20` mismatches still allows up to a `16.1%` true failure rate at 95% confidence. Combining statistical proof with error/latency protection prevents premature legacy decommissioning and silent GC-jitter false trips.

## ADR-006: Optimistic Version Fencing + Postgres `SELECT ... FOR UPDATE`
- **Decision:** Protect `legacy_ledger` / `modern_ledger` mutations with `idempotency_key` and `version <= existing.version` guards, and serialize `MutateState` using PostgreSQL row-level `SELECT ... FOR UPDATE` (in addition to `stateMu` on SQLite).
- **Why:** Prevents out-of-order dual-write skew on ledgers and eliminates lost updates across multi-replica control-plane deployments sharing PostgreSQL 16.
