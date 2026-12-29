package dualwrite

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

func openDualWriteTestStore(t *testing.T) *store.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "dw_unit.db")
	st, err := store.Open(context.Background(), "sqlite://"+dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestVersionFenceBlocksStaleWritesAndIdempotencyNoOp(t *testing.T) {
	ctx := context.Background()
	st := openDualWriteTestStore(t)
	rec := NewReconciler(st)

	// Initial write at version 2.
	if _, err := rec.ExecuteDualWrite(ctx, WriteRequest{
		IdempotencyKey: "idem-v2",
		CustomerID:     "cust-1",
		AmountCents:    5000,
		Currency:       "USD",
		Version:        2,
	}); err != nil {
		t.Fatal(err)
	}

	// Stale version 1 write with different amount must be ignored cleanly by optimistic version fence.
	if _, err := rec.ExecuteDualWrite(ctx, WriteRequest{
		IdempotencyKey: "idem-v2",
		CustomerID:     "cust-1",
		AmountCents:    100,
		Currency:       "USD",
		Version:        1,
	}); err != nil {
		t.Fatal(err)
	}

	rep, err := st.ReconcileLedgers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rep.InSync != 1 || len(rep.DriftedRows) != 0 {
		t.Fatalf("expected 1 row in sync, got %+v", rep)
	}
	leg, _ := st.ListLedgerRows(ctx, "legacy_ledger")
	if leg["idem-v2"].AmountCents != 5000 || leg["idem-v2"].Version != 2 {
		t.Fatalf("stale write clobbered row: %+v", leg["idem-v2"])
	}
}

func TestBidirectionalAndTargetedRepair(t *testing.T) {
	ctx := context.Background()
	st := openDualWriteTestStore(t)
	rec := NewReconciler(st)

	_, _ = rec.ExecuteDualWrite(ctx, WriteRequest{IdempotencyKey: "k-drop", AmountCents: 1000, Version: 1, FaultMode: "drop_modern"})
	_, _ = rec.ExecuteDualWrite(ctx, WriteRequest{IdempotencyKey: "k-skew", AmountCents: 2000, Version: 1, FaultMode: "amount_skew_modern"})
	_, _ = rec.ExecuteDualWrite(ctx, WriteRequest{IdempotencyKey: "k-orphan", AmountCents: 3000, Version: 1, FaultMode: "orphan_modern"})

	// Targeted forward repair fixes only k-drop.
	res1, err := rec.Repair(ctx, "legacy_to_modern", []string{"k-drop"})
	if err != nil || res1.Repaired != 1 {
		t.Fatalf("targeted repair failed: res=%+v err=%v", res1, err)
	}
	mid, _ := st.ReconcileLedgers(ctx)
	if len(mid.DriftedRows) != 2 {
		t.Fatalf("expected 2 remaining drifted rows (k-skew, k-orphan), got %+v", mid.DriftedRows)
	}

	// Reverse repair (modern_to_legacy) copies modern skew into legacy and adds orphan into legacy.
	res2, err := rec.Repair(ctx, "modern_to_legacy", nil)
	if err != nil || res2.Repaired != 2 {
		t.Fatalf("reverse repair failed: res=%+v err=%v", res2, err)
	}
	after, _ := st.ReconcileLedgers(ctx)
	if len(after.DriftedRows) != 0 || after.InSync != 3 {
		t.Fatalf("expected 3 rows in sync after reverse repair, got %+v", after)
	}
}
