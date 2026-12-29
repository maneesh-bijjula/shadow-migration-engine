package store

import (
	"context"
	"fmt"
	"time"
)

type migration struct {
	version    int
	name       string
	statements []string
}

var migrations = []migration{
	{
		version: 1,
		name:    "initial_migration_control_plane",
		statements: []string{
			`CREATE TABLE IF NOT EXISTS migration_state (
				id INTEGER PRIMARY KEY,
				stage TEXT NOT NULL,
				canary_pct INTEGER NOT NULL DEFAULT 0,
				sample_rate_pct INTEGER NOT NULL DEFAULT 100,
				max_mismatch_rate_pct DOUBLE PRECISION NOT NULL DEFAULT 2.0,
				breaker_window INTEGER NOT NULL DEFAULT 20,
				breaker_tripped INTEGER NOT NULL DEFAULT 0,
				breaker_reason TEXT NOT NULL DEFAULT '',
				parity_flags_json TEXT NOT NULL,
				rules_json TEXT NOT NULL,
				updated_at TEXT NOT NULL
			)`,
			`CREATE TABLE IF NOT EXISTS diff_clusters (
				signature TEXT PRIMARY KEY,
				category TEXT NOT NULL,
				label TEXT NOT NULL,
				status TEXT NOT NULL DEFAULT 'open',
				occurrence_count BIGINT NOT NULL DEFAULT 0,
				total_drift_cents BIGINT NOT NULL DEFAULT 0,
				sample_req_json TEXT NOT NULL,
				sample_legacy_json TEXT NOT NULL,
				sample_modern_json TEXT NOT NULL,
				sample_diffs_json TEXT NOT NULL,
				first_seen_at TEXT NOT NULL,
				last_seen_at TEXT NOT NULL
			)`,
			`CREATE TABLE IF NOT EXISTS shadow_diffs (
				id TEXT PRIMARY KEY,
				request_id TEXT NOT NULL,
				customer_id TEXT NOT NULL,
				served_engine TEXT NOT NULL,
				matched INTEGER NOT NULL,
				cluster_signature TEXT NOT NULL DEFAULT '',
				category TEXT NOT NULL DEFAULT '',
				dollar_drift_cents BIGINT NOT NULL DEFAULT 0,
				legacy_total_cents BIGINT NOT NULL DEFAULT 0,
				modern_total_cents BIGINT NOT NULL DEFAULT 0,
				legacy_usd_cents BIGINT NOT NULL DEFAULT 0,
				modern_usd_cents BIGINT NOT NULL DEFAULT 0,
				latency_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
				created_at TEXT NOT NULL
			)`,
			`CREATE INDEX IF NOT EXISTS idx_shadow_diffs_created ON shadow_diffs (created_at DESC)`,
			`CREATE TABLE IF NOT EXISTS historical_records (
				seq_id BIGINT PRIMARY KEY,
				payload_json TEXT NOT NULL
			)`,
			`CREATE TABLE IF NOT EXISTS backfill_jobs (
				id TEXT PRIMARY KEY,
				status TEXT NOT NULL,
				total_rows BIGINT NOT NULL,
				processed_rows BIGINT NOT NULL DEFAULT 0,
				matched_rows BIGINT NOT NULL DEFAULT 0,
				mismatched_rows BIGINT NOT NULL DEFAULT 0,
				cursor_seq BIGINT NOT NULL DEFAULT 0,
				chunk_size BIGINT NOT NULL DEFAULT 100,
				legacy_sum_cents BIGINT NOT NULL DEFAULT 0,
				modern_sum_cents BIGINT NOT NULL DEFAULT 0,
				legacy_sha256 TEXT NOT NULL DEFAULT '',
				modern_sha256 TEXT NOT NULL DEFAULT '',
				duration_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
				updated_at TEXT NOT NULL
			)`,
			`CREATE TABLE IF NOT EXISTS backfill_chunks (
				job_id TEXT NOT NULL,
				chunk_index BIGINT NOT NULL,
				start_seq BIGINT NOT NULL,
				end_seq BIGINT NOT NULL,
				row_count BIGINT NOT NULL,
				mismatch_count BIGINT NOT NULL,
				legacy_sum_cents BIGINT NOT NULL,
				modern_sum_cents BIGINT NOT NULL,
				legacy_checksum TEXT NOT NULL,
				modern_checksum TEXT NOT NULL,
				status TEXT NOT NULL,
				created_at TEXT NOT NULL,
				PRIMARY KEY (job_id, chunk_index)
			)`,
			`CREATE TABLE IF NOT EXISTS cutover_audit_logs (
				id TEXT PRIMARY KEY,
				event_type TEXT NOT NULL,
				actor TEXT NOT NULL,
				from_state TEXT NOT NULL DEFAULT '',
				to_state TEXT NOT NULL DEFAULT '',
				note TEXT NOT NULL DEFAULT '',
				created_at TEXT NOT NULL
			)`,
			`CREATE INDEX IF NOT EXISTS idx_audit_created ON cutover_audit_logs (created_at DESC)`,
		},
	},
	{
		version: 2,
		name:    "v2_latency_error_cohort_and_webhooks",
		statements: []string{
			`ALTER TABLE shadow_diffs ADD COLUMN region TEXT NOT NULL DEFAULT ''`,
			`ALTER TABLE shadow_diffs ADD COLUMN currency TEXT NOT NULL DEFAULT 'USD'`,
			`ALTER TABLE shadow_diffs ADD COLUMN modern_latency_ms DOUBLE PRECISION NOT NULL DEFAULT 0`,
			`ALTER TABLE shadow_diffs ADD COLUMN modern_error INTEGER NOT NULL DEFAULT 0`,
			`ALTER TABLE migration_state ADD COLUMN max_error_rate_pct DOUBLE PRECISION NOT NULL DEFAULT 1.0`,
			`ALTER TABLE migration_state ADD COLUMN max_p95_ratio DOUBLE PRECISION NOT NULL DEFAULT 3.0`,
			`CREATE TABLE IF NOT EXISTS webhook_deliveries (
				id TEXT PRIMARY KEY,
				event_type TEXT NOT NULL,
				target_url TEXT NOT NULL,
				signature_sha256 TEXT NOT NULL,
				payload_json TEXT NOT NULL,
				status TEXT NOT NULL,
				attempts INTEGER NOT NULL DEFAULT 1,
				last_error TEXT NOT NULL DEFAULT '',
				created_at TEXT NOT NULL
			)`,
			`CREATE INDEX IF NOT EXISTS idx_webhook_created ON webhook_deliveries (created_at DESC)`,
		},
	},
	{
		version: 3,
		name:    "v3_rings_dualwrite_and_generic_proxy",
		statements: []string{
			`ALTER TABLE migration_state ADD COLUMN canary_allowlist_json TEXT NOT NULL DEFAULT '[]'`,
			`ALTER TABLE migration_state ADD COLUMN canary_denylist_json TEXT NOT NULL DEFAULT '[]'`,
			`ALTER TABLE migration_state ADD COLUMN canary_regions_json TEXT NOT NULL DEFAULT '[]'`,
			`CREATE TABLE IF NOT EXISTS legacy_ledger (
				idempotency_key TEXT PRIMARY KEY,
				customer_id TEXT NOT NULL,
				amount_cents BIGINT NOT NULL,
				currency TEXT NOT NULL,
				version BIGINT NOT NULL,
				status TEXT NOT NULL,
				payload_hash TEXT NOT NULL,
				updated_at TEXT NOT NULL
			)`,
			`CREATE TABLE IF NOT EXISTS modern_ledger (
				idempotency_key TEXT PRIMARY KEY,
				customer_id TEXT NOT NULL,
				amount_cents BIGINT NOT NULL,
				currency TEXT NOT NULL,
				version BIGINT NOT NULL,
				status TEXT NOT NULL,
				payload_hash TEXT NOT NULL,
				updated_at TEXT NOT NULL
			)`,
			`CREATE TABLE IF NOT EXISTS dual_write_events (
				id TEXT PRIMARY KEY,
				idempotency_key TEXT NOT NULL,
				fault_injected TEXT NOT NULL DEFAULT '',
				legacy_ok INTEGER NOT NULL,
				modern_ok INTEGER NOT NULL,
				drifted INTEGER NOT NULL,
				created_at TEXT NOT NULL
			)`,
			`CREATE INDEX IF NOT EXISTS idx_dual_write_events_created ON dual_write_events (created_at DESC)`,
			`CREATE TABLE IF NOT EXISTS generic_shadow_logs (
				id TEXT PRIMARY KEY,
				method TEXT NOT NULL,
				path TEXT NOT NULL,
				status_legacy INTEGER NOT NULL,
				status_modern INTEGER NOT NULL,
				matched INTEGER NOT NULL,
				diff_count INTEGER NOT NULL,
				diffs_json TEXT NOT NULL,
				latency_legacy_ms DOUBLE PRECISION NOT NULL,
				latency_modern_ms DOUBLE PRECISION NOT NULL,
				created_at TEXT NOT NULL
			)`,
			`CREATE INDEX IF NOT EXISTS idx_generic_shadow_created ON generic_shadow_logs (created_at DESC)`,
		},
	},
}

func (s *Store) migrate(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version INTEGER PRIMARY KEY,
			name TEXT NOT NULL,
			applied_at TEXT NOT NULL
		)
	`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	for _, m := range migrations {
		var exists int
		if err := s.db.QueryRowContext(ctx, s.rebind(`SELECT COUNT(*) FROM schema_migrations WHERE version = ?`), m.version).Scan(&exists); err != nil {
			return fmt.Errorf("check migration %d: %w", m.version, err)
		}
		if exists > 0 {
			continue
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		for _, stmt := range m.statements {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("apply migration %d (%s): %w", m.version, m.name, err)
			}
		}
		if _, err := tx.ExecContext(
			ctx,
			s.rebind(`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`),
			m.version, m.name, time.Now().UTC().Format(time.RFC3339Nano),
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %d: %w", m.version, err)
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}
