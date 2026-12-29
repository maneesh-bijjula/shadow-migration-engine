package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"
)

type LedgerRow struct {
	IdempotencyKey string `json:"idempotency_key"`
	CustomerID     string `json:"customer_id"`
	AmountCents    int64  `json:"amount_cents"`
	Currency       string `json:"currency"`
	Version        int64  `json:"version"`
	Status         string `json:"status"`
	PayloadHash    string `json:"payload_hash"`
	UpdatedAt      string `json:"updated_at"`
}

type DualWriteEvent struct {
	ID             string `json:"id"`
	IdempotencyKey string `json:"idempotency_key"`
	FaultInjected  string `json:"fault_injected"`
	LegacyOK       bool   `json:"legacy_ok"`
	ModernOK       bool   `json:"modern_ok"`
	Drifted        bool   `json:"drifted"`
	CreatedAt      string `json:"created_at"`
}

type LedgerDriftRow struct {
	IdempotencyKey string     `json:"idempotency_key"`
	Kind           string     `json:"kind"` // missing_in_modern, missing_in_legacy, value_mismatch, version_skew
	DriftCents     int64      `json:"drift_cents"`
	Legacy         *LedgerRow `json:"legacy,omitempty"`
	Modern         *LedgerRow `json:"modern,omitempty"`
}

type ReconciliationReport struct {
	TotalLegacy     int              `json:"total_legacy"`
	TotalModern     int              `json:"total_modern"`
	InSync          int              `json:"in_sync"`
	MissingInModern int              `json:"missing_in_modern"`
	MissingInLegacy int              `json:"missing_in_legacy"`
	ValueMismatch   int              `json:"value_mismatch"`
	VersionSkew     int              `json:"version_skew"`
	TotalDriftCents int64            `json:"total_drift_cents"`
	DriftedRows     []LedgerDriftRow `json:"drifted_rows"`
	RecentEvents    []DualWriteEvent `json:"recent_events"`
}

type GenericShadowLog struct {
	ID              string  `json:"id"`
	Method          string  `json:"method"`
	Path            string  `json:"path"`
	StatusLegacy    int     `json:"status_legacy"`
	StatusModern    int     `json:"status_modern"`
	Matched         bool    `json:"matched"`
	DiffCount       int     `json:"diff_count"`
	DiffsJSON       string  `json:"diffs_json"`
	LatencyLegacyMS float64 `json:"latency_legacy_ms"`
	LatencyModernMS float64 `json:"latency_modern_ms"`
	CreatedAt       string  `json:"created_at"`
}

func ComputeLedgerHash(r LedgerRow) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|%d|%s|%d|%s", r.IdempotencyKey, r.CustomerID, r.AmountCents, r.Currency, r.Version, r.Status)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// UpsertLedgerRow writes to legacy_ledger or modern_ledger using an optimistic version fence
// when enforceVersion is true so stale out-of-order writes cannot clobber newer revisions.
func (s *Store) UpsertLedgerRow(ctx context.Context, table string, r LedgerRow, enforceVersion bool) error {
	if table != "legacy_ledger" && table != "modern_ledger" {
		return fmt.Errorf("invalid ledger table: %s", table)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if r.UpdatedAt == "" {
		r.UpdatedAt = utcNow()
	}
	if r.Currency == "" {
		r.Currency = "USD"
	}
	if r.Status == "" {
		r.Status = "settled"
	}
	r.PayloadHash = ComputeLedgerHash(r)

	var existingVer int64
	err := s.db.QueryRowContext(ctx, s.rebind(`SELECT version FROM `+table+` WHERE idempotency_key = ?`), r.IdempotencyKey).Scan(&existingVer)
	if err == nil && enforceVersion && r.Version <= existingVer {
		return nil // idempotent or stale write safely ignored
	}
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if err == sql.ErrNoRows {
		_, err = s.db.ExecContext(ctx, s.rebind(`
			INSERT INTO `+table+` (idempotency_key, customer_id, amount_cents, currency, version, status, payload_hash, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`), r.IdempotencyKey, r.CustomerID, r.AmountCents, r.Currency, r.Version, r.Status, r.PayloadHash, r.UpdatedAt)
		return err
	}
	_, err = s.db.ExecContext(ctx, s.rebind(`
		UPDATE `+table+` SET
			customer_id = ?, amount_cents = ?, currency = ?, version = ?, status = ?, payload_hash = ?, updated_at = ?
		WHERE idempotency_key = ?
	`), r.CustomerID, r.AmountCents, r.Currency, r.Version, r.Status, r.PayloadHash, r.UpdatedAt, r.IdempotencyKey)
	return err
}

func (s *Store) DeleteLedgerRow(ctx context.Context, table, key string) error {
	if table != "legacy_ledger" && table != "modern_ledger" {
		return fmt.Errorf("invalid ledger table: %s", table)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.ExecContext(ctx, s.rebind(`DELETE FROM `+table+` WHERE idempotency_key = ?`), key)
	return err
}

func (s *Store) RecordDualWriteEvent(ctx context.Context, ev DualWriteEvent) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if ev.ID == "" {
		ev.ID = newID("dw")
	}
	if ev.CreatedAt == "" {
		ev.CreatedAt = utcNow()
	}
	legInt, modInt, driftInt := 0, 0, 0
	if ev.LegacyOK {
		legInt = 1
	}
	if ev.ModernOK {
		modInt = 1
	}
	if ev.Drifted {
		driftInt = 1
	}
	_, err := s.db.ExecContext(ctx, s.rebind(`
		INSERT INTO dual_write_events (id, idempotency_key, fault_injected, legacy_ok, modern_ok, drifted, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`), ev.ID, ev.IdempotencyKey, ev.FaultInjected, legInt, modInt, driftInt, ev.CreatedAt)
	return err
}

func (s *Store) ResetDualWrite(ctx context.Context) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	for _, tbl := range []string{"dual_write_events", "legacy_ledger", "modern_ledger"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+tbl); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) ListLedgerRows(ctx context.Context, table string) (map[string]LedgerRow, error) {
	if table != "legacy_ledger" && table != "modern_ledger" {
		return nil, fmt.Errorf("invalid ledger table: %s", table)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT idempotency_key, customer_id, amount_cents, currency, version, status, payload_hash, updated_at
		FROM `+table+` ORDER BY idempotency_key ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]LedgerRow)
	for rows.Next() {
		var r LedgerRow
		if err := rows.Scan(&r.IdempotencyKey, &r.CustomerID, &r.AmountCents, &r.Currency, &r.Version, &r.Status, &r.PayloadHash, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out[r.IdempotencyKey] = r
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) ListDualWriteEvents(ctx context.Context, limit int) ([]DualWriteEvent, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	rows, err := s.db.QueryContext(ctx, s.rebind(`
		SELECT id, idempotency_key, fault_injected, legacy_ok, modern_ok, drifted, created_at
		FROM dual_write_events ORDER BY created_at DESC LIMIT ?
	`), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]DualWriteEvent, 0)
	for rows.Next() {
		var e DualWriteEvent
		var lOK, mOK, dr int
		if err := rows.Scan(&e.ID, &e.IdempotencyKey, &e.FaultInjected, &lOK, &mOK, &dr, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.LegacyOK = lOK != 0
		e.ModernOK = mOK != 0
		e.Drifted = dr != 0
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ReconcileLedgers performs a dialect-independent full comparison of legacy_ledger vs modern_ledger.
func (s *Store) ReconcileLedgers(ctx context.Context) (ReconciliationReport, error) {
	rep := ReconciliationReport{DriftedRows: make([]LedgerDriftRow, 0)}
	leg, err := s.ListLedgerRows(ctx, "legacy_ledger")
	if err != nil {
		return rep, err
	}
	mod, err := s.ListLedgerRows(ctx, "modern_ledger")
	if err != nil {
		return rep, err
	}
	rep.TotalLegacy = len(leg)
	rep.TotalModern = len(mod)

	keySet := make(map[string]struct{}, len(leg)+len(mod))
	for k := range leg {
		keySet[k] = struct{}{}
	}
	for k := range mod {
		keySet[k] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		l, lok := leg[k]
		m, mok := mod[k]
		switch {
		case lok && !mok:
			lc := l
			rep.MissingInModern++
			rep.TotalDriftCents += absI64(l.AmountCents)
			rep.DriftedRows = append(rep.DriftedRows, LedgerDriftRow{
				IdempotencyKey: k, Kind: "missing_in_modern", DriftCents: absI64(l.AmountCents), Legacy: &lc,
			})
		case !lok && mok:
			mc := m
			rep.MissingInLegacy++
			rep.TotalDriftCents += absI64(m.AmountCents)
			rep.DriftedRows = append(rep.DriftedRows, LedgerDriftRow{
				IdempotencyKey: k, Kind: "missing_in_legacy", DriftCents: absI64(m.AmountCents), Modern: &mc,
			})
		case l.PayloadHash == m.PayloadHash:
			rep.InSync++
		default:
			lc, mc := l, m
			kind := "value_mismatch"
			if l.Version != m.Version && l.AmountCents == m.AmountCents && l.Status == m.Status {
				kind = "version_skew"
				rep.VersionSkew++
			} else {
				rep.ValueMismatch++
			}
			delta := absI64(m.AmountCents - l.AmountCents)
			rep.TotalDriftCents += delta
			rep.DriftedRows = append(rep.DriftedRows, LedgerDriftRow{
				IdempotencyKey: k, Kind: kind, DriftCents: delta, Legacy: &lc, Modern: &mc,
			})
		}
	}

	events, err := s.ListDualWriteEvents(ctx, 25)
	if err != nil {
		return rep, err
	}
	rep.RecentEvents = events
	return rep, nil
}

func (s *Store) RecordGenericShadowLog(ctx context.Context, g GenericShadowLog) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if g.ID == "" {
		g.ID = newID("gpx")
	}
	if g.CreatedAt == "" {
		g.CreatedAt = FormatTS(time.Now())
	}
	mInt := 0
	if g.Matched {
		mInt = 1
	}
	_, err := s.db.ExecContext(ctx, s.rebind(`
		INSERT INTO generic_shadow_logs (
			id, method, path, status_legacy, status_modern, matched, diff_count,
			diffs_json, latency_legacy_ms, latency_modern_ms, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`), g.ID, g.Method, g.Path, g.StatusLegacy, g.StatusModern, mInt, g.DiffCount,
		g.DiffsJSON, g.LatencyLegacyMS, g.LatencyModernMS, g.CreatedAt)
	return err
}

func (s *Store) ListGenericShadowLogs(ctx context.Context, limit int) ([]GenericShadowLog, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	rows, err := s.db.QueryContext(ctx, s.rebind(`
		SELECT id, method, path, status_legacy, status_modern, matched, diff_count,
		       diffs_json, latency_legacy_ms, latency_modern_ms, created_at
		FROM generic_shadow_logs ORDER BY created_at DESC LIMIT ?
	`), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]GenericShadowLog, 0)
	for rows.Next() {
		var g GenericShadowLog
		var mInt int
		if err := rows.Scan(
			&g.ID, &g.Method, &g.Path, &g.StatusLegacy, &g.StatusModern, &mInt, &g.DiffCount,
			&g.DiffsJSON, &g.LatencyLegacyMS, &g.LatencyModernMS, &g.CreatedAt,
		); err != nil {
			return nil, err
		}
		g.Matched = mInt != 0
		out = append(out, g)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func absI64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// NormalizeList deduplicates and trims allowlist/denylist/region entries deterministically.
func NormalizeList(items []string) []string {
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		t := strings.TrimSpace(raw)
		if t == "" {
			continue
		}
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}
