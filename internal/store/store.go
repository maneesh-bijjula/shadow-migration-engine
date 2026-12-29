package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
)

const (
	StageShadow        = "shadow"
	StageCanary5       = "canary_5"
	StageCanary25      = "canary_25"
	StageFull100       = "full_100"
	StageReverseShadow = "reverse_shadow"
)

func StageCanaryPct(stage string) int {
	switch stage {
	case StageCanary5:
		return 5
	case StageCanary25:
		return 25
	case StageFull100, StageReverseShadow:
		return 100
	default:
		return 0
	}
}

type MigrationState struct {
	Stage              string                `json:"stage"`
	CanaryPct          int                   `json:"canary_pct"`
	CanaryAllowlist    []string              `json:"canary_allowlist"`
	CanaryDenylist     []string              `json:"canary_denylist"`
	CanaryRegions      []string              `json:"canary_regions"`
	SampleRatePct      int                   `json:"sample_rate_pct"`
	MaxMismatchRatePct float64               `json:"max_mismatch_rate_pct"`
	MaxErrorRatePct    float64               `json:"max_error_rate_pct"`
	MaxP95Ratio        float64               `json:"max_p95_ratio"`
	BreakerWindow      int                   `json:"breaker_window"`
	BreakerTripped     bool                  `json:"breaker_tripped"`
	BreakerReason      string                `json:"breaker_reason"`
	ParityFlags        engines.ParityFlags   `json:"parity_flags"`
	Rules              diff.EquivalenceRules `json:"rules"`
	UpdatedAt          string                `json:"updated_at"`
}

type DiffCluster struct {
	Signature       string `json:"signature"`
	Category        string `json:"category"`
	Label           string `json:"label"`
	Status          string `json:"status"` // open, accepted, fixed
	OccurrenceCount int64  `json:"occurrence_count"`
	TotalDriftCents int64  `json:"total_drift_cents"`
	SampleReqJSON   string `json:"sample_req_json"`
	SampleLegacy    string `json:"sample_legacy_json"`
	SampleModern    string `json:"sample_modern_json"`
	SampleDiffsJSON string `json:"sample_diffs_json"`
	FirstSeenAt     string `json:"first_seen_at"`
	LastSeenAt      string `json:"last_seen_at"`
}

type ShadowRecord struct {
	ID               string  `json:"id"`
	RequestID        string  `json:"request_id"`
	CustomerID       string  `json:"customer_id"`
	Region           string  `json:"region"`
	Currency         string  `json:"currency"`
	ServedEngine     string  `json:"served_engine"`
	Matched          bool    `json:"matched"`
	ClusterSignature string  `json:"cluster_signature"`
	Category         string  `json:"category"`
	DollarDriftCents int64   `json:"dollar_drift_cents"`
	LegacyTotalCents int64   `json:"legacy_total_cents"`
	ModernTotalCents int64   `json:"modern_total_cents"`
	LegacyUSDCents   int64   `json:"legacy_usd_cents"`
	ModernUSDCents   int64   `json:"modern_usd_cents"`
	LatencyMS        float64 `json:"latency_ms"`
	ModernLatencyMS  float64 `json:"modern_latency_ms"`
	ModernError      bool    `json:"modern_error"`
	CreatedAt        string  `json:"created_at"`
}

type WebhookDelivery struct {
	ID              string `json:"id"`
	EventType       string `json:"event_type"`
	TargetURL       string `json:"target_url"`
	SignatureSHA256 string `json:"signature_sha256"`
	PayloadJSON     string `json:"payload_json"`
	Status          string `json:"status"`
	Attempts        int    `json:"attempts"`
	LastError       string `json:"last_error"`
	CreatedAt       string `json:"created_at"`
}

type CohortStats struct {
	Key          string  `json:"key"`
	Total        int64   `json:"total"`
	Matched      int64   `json:"matched"`
	Mismatched   int64   `json:"mismatched"`
	MatchRatePct float64 `json:"match_rate_pct"`
	DriftCents   int64   `json:"drift_cents"`
}

type LatencySummary struct {
	LegacyP50MS float64 `json:"legacy_p50_ms"`
	LegacyP95MS float64 `json:"legacy_p95_ms"`
	LegacyP99MS float64 `json:"legacy_p99_ms"`
	ModernP50MS float64 `json:"modern_p50_ms"`
	ModernP95MS float64 `json:"modern_p95_ms"`
	ModernP99MS float64 `json:"modern_p99_ms"`
	P95Ratio    float64 `json:"p95_ratio"`
	ErrorCount  int64   `json:"error_count"`
	ErrorPct    float64 `json:"error_pct"`
}

type ParityBucket struct {
	Label        string  `json:"label"`
	Total        int64   `json:"total"`
	Mismatched   int64   `json:"mismatched"`
	MatchRatePct float64 `json:"match_rate_pct"`
	DriftCents   int64   `json:"drift_cents"`
}

type AnalyticsSnapshot struct {
	ByRegion   []CohortStats  `json:"by_region"`
	ByCurrency []CohortStats  `json:"by_currency"`
	Latency    LatencySummary `json:"latency"`
	Series     []ParityBucket `json:"series"`
}

type HistoricalRecord struct {
	SeqID       int64
	PayloadJSON string
}

type BackfillJob struct {
	ID             string  `json:"id"`
	Status         string  `json:"status"` // idle, running, paused, completed, failed_checksum
	TotalRows      int64   `json:"total_rows"`
	ProcessedRows  int64   `json:"processed_rows"`
	MatchedRows    int64   `json:"matched_rows"`
	MismatchedRows int64   `json:"mismatched_rows"`
	CursorSeq      int64   `json:"cursor_seq"`
	ChunkSize      int64   `json:"chunk_size"`
	LegacySumCents int64   `json:"legacy_sum_cents"`
	ModernSumCents int64   `json:"modern_sum_cents"`
	LegacySHA256   string  `json:"legacy_sha256"`
	ModernSHA256   string  `json:"modern_sha256"`
	DurationMS     float64 `json:"duration_ms"`
	UpdatedAt      string  `json:"updated_at"`
}

type BackfillChunk struct {
	JobID          string `json:"job_id"`
	ChunkIndex     int64  `json:"chunk_index"`
	StartSeq       int64  `json:"start_seq"`
	EndSeq         int64  `json:"end_seq"`
	RowCount       int64  `json:"row_count"`
	MismatchCount  int64  `json:"mismatch_count"`
	LegacySumCents int64  `json:"legacy_sum_cents"`
	ModernSumCents int64  `json:"modern_sum_cents"`
	LegacyChecksum string `json:"legacy_checksum"`
	ModernChecksum string `json:"modern_checksum"`
	Status         string `json:"status"`
	CreatedAt      string `json:"created_at"`
}

type AuditLog struct {
	ID        string `json:"id"`
	EventType string `json:"event_type"`
	Actor     string `json:"actor"`
	FromState string `json:"from_state"`
	ToState   string `json:"to_state"`
	Note      string `json:"note"`
	CreatedAt string `json:"created_at"`
}

type ShadowSummary struct {
	TotalExecutions  int64 `json:"total_executions"`
	MatchedCount     int64 `json:"matched_count"`
	MismatchedCount  int64 `json:"mismatched_count"`
	ServedLegacy     int64 `json:"served_legacy"`
	ServedModern     int64 `json:"served_modern"`
	TotalDriftCents  int64 `json:"total_drift_cents"`
	OpenClusters     int64 `json:"open_clusters"`
	RecentTotal      int64 `json:"recent_total"`
	RecentMismatched int64 `json:"recent_mismatched"`
}

type Store struct {
	db      *sql.DB
	dialect string // "sqlite" or "postgres"
	writeMu sync.Mutex
	stateMu sync.Mutex
}

func Open(ctx context.Context, databaseURL string) (*Store, error) {
	dialect := "sqlite"
	dsn := databaseURL
	driver := "sqlite"

	switch {
	case strings.HasPrefix(databaseURL, "postgres://"), strings.HasPrefix(databaseURL, "postgresql://"):
		dialect = "postgres"
		driver = "pgx"
	case strings.HasPrefix(databaseURL, "sqlite://"):
		raw := strings.TrimPrefix(databaseURL, "sqlite://")
		if raw != ":memory:" && !strings.HasPrefix(raw, "file:") {
			if err := os.MkdirAll(filepath.Dir(raw), 0o755); err != nil {
				return nil, fmt.Errorf("create sqlite dir: %w", err)
			}
			dsn = raw + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
		} else {
			dsn = raw
		}
	default:
		if err := os.MkdirAll(filepath.Dir(databaseURL), 0o755); err != nil {
			return nil, fmt.Errorf("create sqlite dir: %w", err)
		}
		dsn = databaseURL + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
	}

	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", dialect, err)
	}
	if dialect == "sqlite" {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
	} else {
		db.SetMaxOpenConns(16)
		db.SetMaxIdleConns(8)
		db.SetConnMaxLifetime(15 * time.Minute)
	}

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping %s: %w", dialect, err)
	}

	s := &Store{db: db, dialect: dialect}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.seedDefaults(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Dialect() string { return s.dialect }
func (s *Store) Close() error    { return s.db.Close() }
func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) rebind(q string) string {
	if s.dialect != "postgres" {
		return q
	}
	var b strings.Builder
	idx := 1
	for i := 0; i < len(q); i++ {
		if q[i] == '?' {
			fmt.Fprintf(&b, "$%d", idx)
			idx++
		} else {
			b.WriteByte(q[i])
		}
	}
	return b.String()
}

func (s *Store) seedDefaults(ctx context.Context) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var count int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM migration_state WHERE id = 1").Scan(&count); err != nil {
		return err
	}
	now := utcNow()
	if count == 0 {
		flagsJSON, _ := json.Marshal(engines.ParityFlags{})
		rulesJSON, _ := json.Marshal(diff.DefaultRules())
		_, err := s.db.ExecContext(ctx, s.rebind(`
			INSERT INTO migration_state (
				id, stage, canary_pct, sample_rate_pct, max_mismatch_rate_pct,
				max_error_rate_pct, max_p95_ratio,
				breaker_window, breaker_tripped, breaker_reason, parity_flags_json, rules_json, updated_at
			) VALUES (1, ?, 0, 100, 2.0, 1.0, 3.0, 20, 0, '', ?, ?, ?)
		`), StageShadow, string(flagsJSON), string(rulesJSON), now)
		if err != nil {
			return fmt.Errorf("seed migration_state: %w", err)
		}
		_, _ = s.db.ExecContext(ctx, s.rebind(`
			INSERT INTO cutover_audit_logs (id, event_type, actor, from_state, to_state, note, created_at)
			VALUES (?, 'bootstrap', 'platform', '', ?, 'Initialized migration control plane in shadow mode.', ?)
		`), newID("aud"), StageShadow, now)
	}

	// Seed 1,000 deterministic historical enterprise billing records for resumable backfill verification.
	var histCount int64
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM historical_records").Scan(&histCount); err != nil {
		return err
	}
	if histCount == 0 {
		records := engines.GenerateTrafficBatch(1000, 20261229)
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		stmt, err := tx.PrepareContext(ctx, s.rebind(`INSERT INTO historical_records (seq_id, payload_json) VALUES (?, ?)`))
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		defer stmt.Close()
		for i, rec := range records {
			raw, _ := json.Marshal(rec)
			if _, err := stmt.ExecContext(ctx, int64(i+1), string(raw)); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("seed historical record %d: %w", i+1, err)
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) GetState(ctx context.Context) (MigrationState, error) {
	var st MigrationState
	var tripped int
	var flagsRaw, rulesRaw, allowRaw, denyRaw, regionsRaw string
	err := s.db.QueryRowContext(ctx, `
		SELECT stage, canary_pct, sample_rate_pct, max_mismatch_rate_pct,
		       max_error_rate_pct, max_p95_ratio,
		       canary_allowlist_json, canary_denylist_json, canary_regions_json,
		       breaker_window, breaker_tripped, breaker_reason, parity_flags_json, rules_json, updated_at
		FROM migration_state WHERE id = 1
	`).Scan(
		&st.Stage, &st.CanaryPct, &st.SampleRatePct, &st.MaxMismatchRatePct,
		&st.MaxErrorRatePct, &st.MaxP95Ratio,
		&allowRaw, &denyRaw, &regionsRaw,
		&st.BreakerWindow, &tripped, &st.BreakerReason, &flagsRaw, &rulesRaw, &st.UpdatedAt,
	)
	if err != nil {
		return st, err
	}
	st.BreakerTripped = tripped != 0
	_ = json.Unmarshal([]byte(flagsRaw), &st.ParityFlags)
	_ = json.Unmarshal([]byte(rulesRaw), &st.Rules)
	_ = json.Unmarshal([]byte(allowRaw), &st.CanaryAllowlist)
	_ = json.Unmarshal([]byte(denyRaw), &st.CanaryDenylist)
	_ = json.Unmarshal([]byte(regionsRaw), &st.CanaryRegions)
	if st.CanaryAllowlist == nil {
		st.CanaryAllowlist = []string{}
	}
	if st.CanaryDenylist == nil {
		st.CanaryDenylist = []string{}
	}
	if st.CanaryRegions == nil {
		st.CanaryRegions = []string{}
	}
	return st, nil
}

func (s *Store) UpdateState(ctx context.Context, st MigrationState) error {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.updateStateLocked(ctx, st)
}

func (s *Store) updateStateLocked(ctx context.Context, st MigrationState) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	flagsJSON, _ := json.Marshal(st.ParityFlags)
	rulesJSON, _ := json.Marshal(st.Rules)
	allowJSON, _ := json.Marshal(NormalizeList(st.CanaryAllowlist))
	denyJSON, _ := json.Marshal(NormalizeList(st.CanaryDenylist))
	regionsJSON, _ := json.Marshal(NormalizeList(st.CanaryRegions))
	tripped := 0
	if st.BreakerTripped {
		tripped = 1
	}
	now := utcNow()
	_, err := s.db.ExecContext(ctx, s.rebind(`
		UPDATE migration_state SET
			stage = ?, canary_pct = ?, sample_rate_pct = ?, max_mismatch_rate_pct = ?,
			max_error_rate_pct = ?, max_p95_ratio = ?,
			canary_allowlist_json = ?, canary_denylist_json = ?, canary_regions_json = ?,
			breaker_window = ?, breaker_tripped = ?, breaker_reason = ?,
			parity_flags_json = ?, rules_json = ?, updated_at = ?
		WHERE id = 1
	`), st.Stage, st.CanaryPct, st.SampleRatePct, st.MaxMismatchRatePct,
		st.MaxErrorRatePct, st.MaxP95Ratio,
		string(allowJSON), string(denyJSON), string(regionsJSON),
		st.BreakerWindow, tripped, st.BreakerReason, string(flagsJSON), string(rulesJSON), now)
	return err
}

// MutateState atomically applies fn to the singleton migration_state row.
// On SQLite it serializes via stateMu; on PostgreSQL it also acquires a row-level
// SELECT ... FOR UPDATE lock inside a transaction so multiple replicas cannot lose updates.
func (s *Store) MutateState(ctx context.Context, fn func(st *MigrationState) error) (MigrationState, error) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if s.dialect != "postgres" {
		st, err := s.GetState(ctx)
		if err != nil {
			return st, err
		}
		if err := fn(&st); err != nil {
			return st, err
		}
		if err := s.updateStateLocked(ctx, st); err != nil {
			return st, err
		}
		return st, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return MigrationState{}, err
	}
	st, err := scanMigrationState(tx.QueryRowContext(ctx, `
		SELECT stage, canary_pct, sample_rate_pct, max_mismatch_rate_pct,
		       max_error_rate_pct, max_p95_ratio,
		       canary_allowlist_json, canary_denylist_json, canary_regions_json,
		       breaker_window, breaker_tripped, breaker_reason, parity_flags_json, rules_json, updated_at
		FROM migration_state WHERE id = 1 FOR UPDATE
	`))
	if err != nil {
		_ = tx.Rollback()
		return st, err
	}
	if err := fn(&st); err != nil {
		_ = tx.Rollback()
		return st, err
	}
	flagsJSON, _ := json.Marshal(st.ParityFlags)
	rulesJSON, _ := json.Marshal(st.Rules)
	allowJSON, _ := json.Marshal(NormalizeList(st.CanaryAllowlist))
	denyJSON, _ := json.Marshal(NormalizeList(st.CanaryDenylist))
	regionsJSON, _ := json.Marshal(NormalizeList(st.CanaryRegions))
	tripped := 0
	if st.BreakerTripped {
		tripped = 1
	}
	now := utcNow()
	if _, err := tx.ExecContext(ctx, s.rebind(`
		UPDATE migration_state SET
			stage = ?, canary_pct = ?, sample_rate_pct = ?, max_mismatch_rate_pct = ?,
			max_error_rate_pct = ?, max_p95_ratio = ?,
			canary_allowlist_json = ?, canary_denylist_json = ?, canary_regions_json = ?,
			breaker_window = ?, breaker_tripped = ?, breaker_reason = ?,
			parity_flags_json = ?, rules_json = ?, updated_at = ?
		WHERE id = 1
	`), st.Stage, st.CanaryPct, st.SampleRatePct, st.MaxMismatchRatePct,
		st.MaxErrorRatePct, st.MaxP95Ratio,
		string(allowJSON), string(denyJSON), string(regionsJSON),
		st.BreakerWindow, tripped, st.BreakerReason, string(flagsJSON), string(rulesJSON), now); err != nil {
		_ = tx.Rollback()
		return st, err
	}
	if err := tx.Commit(); err != nil {
		return st, err
	}
	st.UpdatedAt = now
	return st, nil
}

func scanMigrationState(row *sql.Row) (MigrationState, error) {
	var st MigrationState
	var tripped int
	var flagsRaw, rulesRaw, allowRaw, denyRaw, regionsRaw string
	err := row.Scan(
		&st.Stage, &st.CanaryPct, &st.SampleRatePct, &st.MaxMismatchRatePct,
		&st.MaxErrorRatePct, &st.MaxP95Ratio,
		&allowRaw, &denyRaw, &regionsRaw,
		&st.BreakerWindow, &tripped, &st.BreakerReason, &flagsRaw, &rulesRaw, &st.UpdatedAt,
	)
	if err != nil {
		return st, err
	}
	st.BreakerTripped = tripped != 0
	_ = json.Unmarshal([]byte(flagsRaw), &st.ParityFlags)
	_ = json.Unmarshal([]byte(rulesRaw), &st.Rules)
	_ = json.Unmarshal([]byte(allowRaw), &st.CanaryAllowlist)
	_ = json.Unmarshal([]byte(denyRaw), &st.CanaryDenylist)
	_ = json.Unmarshal([]byte(regionsRaw), &st.CanaryRegions)
	if st.CanaryAllowlist == nil {
		st.CanaryAllowlist = []string{}
	}
	if st.CanaryDenylist == nil {
		st.CanaryDenylist = []string{}
	}
	if st.CanaryRegions == nil {
		st.CanaryRegions = []string{}
	}
	return st, nil
}

func (s *Store) RecordShadowOutcome(
	ctx context.Context,
	rec ShadowRecord,
	cmp diff.ComparisonResult,
	redactedReq engines.QuoteRequest,
	legacy engines.QuoteResponse,
	modern engines.QuoteResponse,
) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	now := utcNow()
	if rec.ID == "" {
		rec.ID = newID("shd")
	}
	if rec.CreatedAt == "" {
		rec.CreatedAt = now
	}
	matchedInt := 0
	if rec.Matched {
		matchedInt = 1
	}
	errInt := 0
	if rec.ModernError {
		errInt = 1
	}
	if rec.Currency == "" {
		rec.Currency = "USD"
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.rebind(`
		INSERT INTO shadow_diffs (
			id, request_id, customer_id, region, currency, served_engine, matched, cluster_signature, category,
			dollar_drift_cents, legacy_total_cents, modern_total_cents, legacy_usd_cents, modern_usd_cents,
			latency_ms, modern_latency_ms, modern_error, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`), rec.ID, rec.RequestID, rec.CustomerID, rec.Region, rec.Currency, rec.ServedEngine, matchedInt, rec.ClusterSignature, rec.Category,
		rec.DollarDriftCents, rec.LegacyTotalCents, rec.ModernTotalCents, rec.LegacyUSDCents, rec.ModernUSDCents,
		rec.LatencyMS, rec.ModernLatencyMS, errInt, rec.CreatedAt); err != nil {
		_ = tx.Rollback()
		return err
	}

	if !cmp.Matched {
		reqRaw, _ := json.Marshal(redactedReq)
		legRaw, _ := json.Marshal(legacy)
		modRaw, _ := json.Marshal(modern)
		diffsRaw, _ := json.Marshal(cmp.FieldDiffs)
		_, err := tx.ExecContext(ctx, s.rebind(`
			INSERT INTO diff_clusters (
				signature, category, label, status, occurrence_count, total_drift_cents,
				sample_req_json, sample_legacy_json, sample_modern_json, sample_diffs_json,
				first_seen_at, last_seen_at
			) VALUES (?, ?, ?, 'open', 1, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (signature) DO UPDATE SET
				occurrence_count = diff_clusters.occurrence_count + 1,
				total_drift_cents = diff_clusters.total_drift_cents + excluded.total_drift_cents,
				last_seen_at = excluded.last_seen_at
		`), cmp.ClusterSignature, cmp.Category, cmp.ClusterLabel, cmp.DollarDriftCents,
			string(reqRaw), string(legRaw), string(modRaw), string(diffsRaw), now, now)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) GetShadowSummary(ctx context.Context, recentWindow int) (ShadowSummary, error) {
	var sum ShadowSummary
	err := s.db.QueryRowContext(ctx, `
		SELECT
			COUNT(*),
			COALESCE(SUM(CASE WHEN matched = 1 THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN matched = 0 THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN served_engine = 'legacy' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN served_engine = 'modern' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(dollar_drift_cents), 0)
		FROM shadow_diffs
	`).Scan(&sum.TotalExecutions, &sum.MatchedCount, &sum.MismatchedCount, &sum.ServedLegacy, &sum.ServedModern, &sum.TotalDriftCents)
	if err != nil {
		return sum, err
	}

	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM diff_clusters WHERE status = 'open'`).Scan(&sum.OpenClusters)

	if recentWindow <= 0 {
		recentWindow = 20
	}
	rows, err := s.db.QueryContext(ctx, s.rebind(`SELECT matched FROM shadow_diffs ORDER BY created_at DESC LIMIT ?`), recentWindow)
	if err != nil {
		return sum, err
	}
	defer rows.Close()
	for rows.Next() {
		var m int
		if err := rows.Scan(&m); err == nil {
			sum.RecentTotal++
			if m == 0 {
				sum.RecentMismatched++
			}
		}
	}
	if err := rows.Err(); err != nil {
		return sum, err
	}
	return sum, nil
}

func (s *Store) ListClusters(ctx context.Context) ([]DiffCluster, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT signature, category, label, status, occurrence_count, total_drift_cents,
		       sample_req_json, sample_legacy_json, sample_modern_json, sample_diffs_json,
		       first_seen_at, last_seen_at
		FROM diff_clusters
		ORDER BY total_drift_cents DESC, occurrence_count DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]DiffCluster, 0)
	for rows.Next() {
		var c DiffCluster
		if err := rows.Scan(
			&c.Signature, &c.Category, &c.Label, &c.Status, &c.OccurrenceCount, &c.TotalDriftCents,
			&c.SampleReqJSON, &c.SampleLegacy, &c.SampleModern, &c.SampleDiffsJSON,
			&c.FirstSeenAt, &c.LastSeenAt,
		); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) GetCluster(ctx context.Context, sig string) (*DiffCluster, error) {
	var c DiffCluster
	err := s.db.QueryRowContext(ctx, s.rebind(`
		SELECT signature, category, label, status, occurrence_count, total_drift_cents,
		       sample_req_json, sample_legacy_json, sample_modern_json, sample_diffs_json,
		       first_seen_at, last_seen_at
		FROM diff_clusters WHERE signature = ?
	`), sig).Scan(
		&c.Signature, &c.Category, &c.Label, &c.Status, &c.OccurrenceCount, &c.TotalDriftCents,
		&c.SampleReqJSON, &c.SampleLegacy, &c.SampleModern, &c.SampleDiffsJSON,
		&c.FirstSeenAt, &c.LastSeenAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

func (s *Store) SetClusterStatus(ctx context.Context, sig, status string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.db.ExecContext(ctx, s.rebind(`UPDATE diff_clusters SET status = ? WHERE signature = ?`), status, sig)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (s *Store) ResetShadowData(ctx context.Context) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM shadow_diffs`); err != nil {
		_ = tx.Rollback()
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM diff_clusters`); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *Store) ListRecentShadow(ctx context.Context, limit int) ([]ShadowRecord, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, s.rebind(`
		SELECT id, request_id, customer_id, region, currency, served_engine, matched, cluster_signature, category,
		       dollar_drift_cents, legacy_total_cents, modern_total_cents, legacy_usd_cents, modern_usd_cents,
		       latency_ms, modern_latency_ms, modern_error, created_at
		FROM shadow_diffs ORDER BY created_at DESC LIMIT ?
	`), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ShadowRecord, 0)
	for rows.Next() {
		var r ShadowRecord
		var matchedInt, errInt int
		if err := rows.Scan(
			&r.ID, &r.RequestID, &r.CustomerID, &r.Region, &r.Currency, &r.ServedEngine, &matchedInt, &r.ClusterSignature, &r.Category,
			&r.DollarDriftCents, &r.LegacyTotalCents, &r.ModernTotalCents, &r.LegacyUSDCents, &r.ModernUSDCents,
			&r.LatencyMS, &r.ModernLatencyMS, &errInt, &r.CreatedAt,
		); err != nil {
			return nil, err
		}
		r.Matched = matchedInt != 0
		r.ModernError = errInt != 0
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) CountHistoricalRecords(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM historical_records`).Scan(&n)
	return n, err
}

func (s *Store) FetchHistoricalChunk(ctx context.Context, afterSeq, limit int64) ([]HistoricalRecord, error) {
	rows, err := s.db.QueryContext(ctx, s.rebind(`
		SELECT seq_id, payload_json FROM historical_records WHERE seq_id > ? ORDER BY seq_id ASC LIMIT ?
	`), afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]HistoricalRecord, 0, limit)
	for rows.Next() {
		var h HistoricalRecord
		if err := rows.Scan(&h.SeqID, &h.PayloadJSON); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) GetLatestBackfillJob(ctx context.Context) (*BackfillJob, error) {
	var j BackfillJob
	err := s.db.QueryRowContext(ctx, `
		SELECT id, status, total_rows, processed_rows, matched_rows, mismatched_rows,
		       cursor_seq, chunk_size, legacy_sum_cents, modern_sum_cents,
		       legacy_sha256, modern_sha256, duration_ms, updated_at
		FROM backfill_jobs ORDER BY updated_at DESC LIMIT 1
	`).Scan(
		&j.ID, &j.Status, &j.TotalRows, &j.ProcessedRows, &j.MatchedRows, &j.MismatchedRows,
		&j.CursorSeq, &j.ChunkSize, &j.LegacySumCents, &j.ModernSumCents,
		&j.LegacySHA256, &j.ModernSHA256, &j.DurationMS, &j.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &j, nil
}

func (s *Store) UpsertBackfillJob(ctx context.Context, j BackfillJob) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	j.UpdatedAt = utcNow()
	_, err := s.db.ExecContext(ctx, s.rebind(`
		INSERT INTO backfill_jobs (
			id, status, total_rows, processed_rows, matched_rows, mismatched_rows,
			cursor_seq, chunk_size, legacy_sum_cents, modern_sum_cents,
			legacy_sha256, modern_sha256, duration_ms, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			status = excluded.status,
			processed_rows = excluded.processed_rows,
			matched_rows = excluded.matched_rows,
			mismatched_rows = excluded.mismatched_rows,
			cursor_seq = excluded.cursor_seq,
			legacy_sum_cents = excluded.legacy_sum_cents,
			modern_sum_cents = excluded.modern_sum_cents,
			legacy_sha256 = excluded.legacy_sha256,
			modern_sha256 = excluded.modern_sha256,
			duration_ms = excluded.duration_ms,
			updated_at = excluded.updated_at
	`), j.ID, j.Status, j.TotalRows, j.ProcessedRows, j.MatchedRows, j.MismatchedRows,
		j.CursorSeq, j.ChunkSize, j.LegacySumCents, j.ModernSumCents,
		j.LegacySHA256, j.ModernSHA256, j.DurationMS, j.UpdatedAt)
	return err
}

func (s *Store) RecordBackfillChunk(ctx context.Context, ch BackfillChunk) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	ch.CreatedAt = utcNow()
	_, err := s.db.ExecContext(ctx, s.rebind(`
		INSERT INTO backfill_chunks (
			job_id, chunk_index, start_seq, end_seq, row_count, mismatch_count,
			legacy_sum_cents, modern_sum_cents, legacy_checksum, modern_checksum, status, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (job_id, chunk_index) DO UPDATE SET
			row_count = excluded.row_count,
			mismatch_count = excluded.mismatch_count,
			legacy_sum_cents = excluded.legacy_sum_cents,
			modern_sum_cents = excluded.modern_sum_cents,
			legacy_checksum = excluded.legacy_checksum,
			modern_checksum = excluded.modern_checksum,
			status = excluded.status
	`), ch.JobID, ch.ChunkIndex, ch.StartSeq, ch.EndSeq, ch.RowCount, ch.MismatchCount,
		ch.LegacySumCents, ch.ModernSumCents, ch.LegacyChecksum, ch.ModernChecksum, ch.Status, ch.CreatedAt)
	return err
}

func (s *Store) ListBackfillChunks(ctx context.Context, jobID string) ([]BackfillChunk, error) {
	rows, err := s.db.QueryContext(ctx, s.rebind(`
		SELECT job_id, chunk_index, start_seq, end_seq, row_count, mismatch_count,
		       legacy_sum_cents, modern_sum_cents, legacy_checksum, modern_checksum, status, created_at
		FROM backfill_chunks WHERE job_id = ? ORDER BY chunk_index ASC
	`), jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]BackfillChunk, 0)
	for rows.Next() {
		var c BackfillChunk
		if err := rows.Scan(
			&c.JobID, &c.ChunkIndex, &c.StartSeq, &c.EndSeq, &c.RowCount, &c.MismatchCount,
			&c.LegacySumCents, &c.ModernSumCents, &c.LegacyChecksum, &c.ModernChecksum, &c.Status, &c.CreatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) ResetBackfill(ctx context.Context) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM backfill_chunks`); err != nil {
		_ = tx.Rollback()
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM backfill_jobs`); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *Store) AppendAudit(ctx context.Context, eventType, actor, fromState, toState, note string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	now := utcNow()
	_, err := s.db.ExecContext(ctx, s.rebind(`
		INSERT INTO cutover_audit_logs (id, event_type, actor, from_state, to_state, note, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`), newID("aud"), eventType, actor, fromState, toState, note, now)
	return err
}

func (s *Store) ListAuditLogs(ctx context.Context, limit int) ([]AuditLog, error) {
	if limit <= 0 || limit > 250 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, s.rebind(`
		SELECT id, event_type, actor, from_state, to_state, note, created_at
		FROM cutover_audit_logs ORDER BY created_at DESC LIMIT ?
	`), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]AuditLog, 0)
	for rows.Next() {
		var a AuditLog
		if err := rows.Scan(&a.ID, &a.EventType, &a.Actor, &a.FromState, &a.ToState, &a.Note, &a.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) RecordWebhookDelivery(ctx context.Context, d WebhookDelivery) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if d.ID == "" {
		d.ID = newID("wh")
	}
	if d.CreatedAt == "" {
		d.CreatedAt = utcNow()
	}
	_, err := s.db.ExecContext(ctx, s.rebind(`
		INSERT INTO webhook_deliveries (
			id, event_type, target_url, signature_sha256, payload_json, status, attempts, last_error, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`), d.ID, d.EventType, d.TargetURL, d.SignatureSHA256, d.PayloadJSON, d.Status, d.Attempts, d.LastError, d.CreatedAt)
	return err
}

func (s *Store) ListWebhookDeliveries(ctx context.Context, limit int) ([]WebhookDelivery, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, s.rebind(`
		SELECT id, event_type, target_url, signature_sha256, payload_json, status, attempts, last_error, created_at
		FROM webhook_deliveries ORDER BY created_at DESC LIMIT ?
	`), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]WebhookDelivery, 0)
	for rows.Next() {
		var d WebhookDelivery
		if err := rows.Scan(&d.ID, &d.EventType, &d.TargetURL, &d.SignatureSHA256, &d.PayloadJSON, &d.Status, &d.Attempts, &d.LastError, &d.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) GetAnalytics(ctx context.Context) (AnalyticsSnapshot, error) {
	var snap AnalyticsSnapshot
	rows, err := s.db.QueryContext(ctx, `
		SELECT region, currency, matched, dollar_drift_cents, latency_ms, modern_latency_ms, modern_error
		FROM shadow_diffs ORDER BY created_at ASC
	`)
	if err != nil {
		return snap, err
	}
	defer rows.Close()

	regMap := make(map[string]*CohortStats)
	curMap := make(map[string]*CohortStats)
	var legLats, modLats []float64
	var errCount int64
	type ptRaw struct {
		matched bool
		drift   int64
	}
	var allPts []ptRaw

	for rows.Next() {
		var reg, cur string
		var matchedInt, errInt int
		var drift int64
		var legMS, modMS float64
		if err := rows.Scan(&reg, &cur, &matchedInt, &drift, &legMS, &modMS, &errInt); err != nil {
			return snap, err
		}
		if reg == "" {
			reg = "UNKNOWN"
		}
		if cur == "" {
			cur = "USD"
		}
		matched := matchedInt != 0
		if errInt != 0 {
			errCount++
		}
		legLats = append(legLats, legMS)
		modLats = append(modLats, modMS)
		allPts = append(allPts, ptRaw{matched: matched, drift: drift})

		rs := regMap[reg]
		if rs == nil {
			rs = &CohortStats{Key: reg}
			regMap[reg] = rs
		}
		rs.Total++
		rs.DriftCents += drift
		if matched {
			rs.Matched++
		} else {
			rs.Mismatched++
		}

		cs := curMap[cur]
		if cs == nil {
			cs = &CohortStats{Key: cur}
			curMap[cur] = cs
		}
		cs.Total++
		cs.DriftCents += drift
		if matched {
			cs.Matched++
		} else {
			cs.Mismatched++
		}
	}
	if err := rows.Err(); err != nil {
		return snap, err
	}

	snap.ByRegion = finalizeCohorts(regMap)
	snap.ByCurrency = finalizeCohorts(curMap)
	snap.Latency = LatencySummary{
		LegacyP50MS: round2(pctFloat(legLats, 50)),
		LegacyP95MS: round2(pctFloat(legLats, 95)),
		LegacyP99MS: round2(pctFloat(legLats, 99)),
		ModernP50MS: round2(pctFloat(modLats, 50)),
		ModernP95MS: round2(pctFloat(modLats, 95)),
		ModernP99MS: round2(pctFloat(modLats, 99)),
		ErrorCount:  errCount,
	}
	if len(allPts) > 0 {
		snap.Latency.ErrorPct = round2((float64(errCount) / float64(len(allPts))) * 100.0)
	}
	if snap.Latency.LegacyP95MS > 0.001 {
		snap.Latency.P95Ratio = round2(snap.Latency.ModernP95MS / snap.Latency.LegacyP95MS)
	} else {
		snap.Latency.P95Ratio = 1.0
	}

	// Build up to 12 chronological buckets for the parity/drift sparkline.
	n := len(allPts)
	if n > 0 {
		numBuckets := 12
		if n < numBuckets {
			numBuckets = n
		}
		bucketSize := (n + numBuckets - 1) / numBuckets
		for b := 0; b < n; b += bucketSize {
			end := b + bucketSize
			if end > n {
				end = n
			}
			var matched, mismatched, drift int64
			for _, p := range allPts[b:end] {
				drift += p.drift
				if p.matched {
					matched++
				} else {
					mismatched++
				}
			}
			tot := matched + mismatched
			snap.Series = append(snap.Series, ParityBucket{
				Label:        fmt.Sprintf("%d-%d", b+1, end),
				Total:        tot,
				Mismatched:   mismatched,
				MatchRatePct: round2((float64(matched) / float64(tot)) * 100.0),
				DriftCents:   drift,
			})
		}
	}
	return snap, nil
}

func finalizeCohorts(m map[string]*CohortStats) []CohortStats {
	out := make([]CohortStats, 0, len(m))
	for _, c := range m {
		if c.Total > 0 {
			c.MatchRatePct = round2((float64(c.Matched) / float64(c.Total)) * 100.0)
		}
		out = append(out, *c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DriftCents != out[j].DriftCents {
			return out[i].DriftCents > out[j].DriftCents
		}
		return out[i].Key < out[j].Key
	})
	return out
}

func pctFloat(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := make([]float64, len(vals))
	copy(cp, vals)
	sort.Float64s(cp)
	idx := int(math.Round((p / 100.0) * float64(len(cp)-1)))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

// TimestampLayout uses fixed 9-digit fractional UTC nanoseconds so lexicographical
// SQL ORDER BY created_at matches chronological order across SQLite and PostgreSQL.
const TimestampLayout = "2006-01-02T15:04:05.000000000Z"

func FormatTS(t time.Time) string {
	return t.UTC().Format(TimestampLayout)
}

func utcNow() string {
	return FormatTS(time.Now())
}

// Percentile returns the nearest-rank percentile p in [0, 100] without mutating vals.
func Percentile(vals []float64, p float64) float64 {
	return pctFloat(vals, p)
}

// WilsonUpperBoundPct returns the one-sided 95% Wilson score confidence upper bound (in %)
// for k failures in n trials (z = 1.959964). Returns 100 when n <= 0.
func WilsonUpperBoundPct(failures, total int64) float64 {
	if total <= 0 {
		return 100.0
	}
	if failures < 0 {
		failures = 0
	}
	if failures > total {
		failures = total
	}
	const z = 1.959963984540054
	z2 := z * z
	n := float64(total)
	p := float64(failures) / n
	denom := 1.0 + z2/n
	center := p + z2/(2.0*n)
	margin := z * math.Sqrt((p*(1.0-p)+z2/(4.0*n))/n)
	upper := (center + margin) / denom
	if upper > 1.0 {
		upper = 1.0
	}
	return round2(upper * 100.0)
}

// RecommendedCleanSampleSize computes the minimum clean transactions (k=0) needed for the
// 95% Wilson upper bound to fall strictly below slaPct%.
func RecommendedCleanSampleSize(slaPct float64) int {
	if slaPct <= 0 {
		return 10000
	}
	p := slaPct / 100.0
	if p >= 1 {
		return 1
	}
	const z2 = 1.959963984540054 * 1.959963984540054
	return int(math.Ceil(z2 * (1.0 - p) / p))
}

func NewID(prefix string) string { return newID(prefix) }

func newID(prefix string) string {
	var b [5]byte
	_, _ = rand.Read(b[:])
	return prefix + "-" + hex.EncodeToString(b[:])
}
