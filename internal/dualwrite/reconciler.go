package dualwrite

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

type WriteRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	CustomerID     string `json:"customer_id"`
	AmountCents    int64  `json:"amount_cents"`
	Currency       string `json:"currency"`
	Version        int64  `json:"version"`
	Status         string `json:"status"`
	FaultMode      string `json:"fault_mode"` // "", drop_modern, stale_version_modern, amount_skew_modern, orphan_modern
}

type WriteOutcome struct {
	IdempotencyKey string `json:"idempotency_key"`
	LegacyOK       bool   `json:"legacy_ok"`
	ModernOK       bool   `json:"modern_ok"`
	Drifted        bool   `json:"drifted"`
	FaultMode      string `json:"fault_mode"`
}

type Reconciler struct {
	store *store.Store
}

func NewReconciler(st *store.Store) *Reconciler {
	return &Reconciler{store: st}
}

// ExecuteDualWrite writes a state mutation to legacy_ledger and modern_ledger using idempotency keys
// and optimistic version guards, with optional fault modes to simulate real dual-write failure skew.
func (r *Reconciler) ExecuteDualWrite(ctx context.Context, req WriteRequest) (WriteOutcome, error) {
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = store.NewID("idem")
	}
	if req.CustomerID == "" {
		req.CustomerID = "cust-1001"
	}
	if req.Currency == "" {
		req.Currency = "USD"
	}
	if req.Version <= 0 {
		req.Version = 1
	}
	if req.Status == "" {
		req.Status = "settled"
	}

	row := store.LedgerRow{
		IdempotencyKey: req.IdempotencyKey,
		CustomerID:     req.CustomerID,
		AmountCents:    req.AmountCents,
		Currency:       req.Currency,
		Version:        req.Version,
		Status:         req.Status,
	}

	legOK, modOK, drifted := true, true, false

	// Simulate orphan write in modern (legacy write timed out after modern succeeded).
	if req.FaultMode == "orphan_modern" {
		legOK = false
		drifted = true
	} else {
		if err := r.store.UpsertLedgerRow(ctx, "legacy_ledger", row, true); err != nil {
			return WriteOutcome{}, err
		}
	}

	switch req.FaultMode {
	case "drop_modern":
		modOK = false
		drifted = true
	case "amount_skew_modern":
		skew := row
		skew.AmountCents += 199
		drifted = true
		if err := r.store.UpsertLedgerRow(ctx, "modern_ledger", skew, true); err != nil {
			return WriteOutcome{}, err
		}
	case "stale_version_modern":
		stale := row
		if stale.Version > 1 {
			stale.Version--
		} else {
			stale.Version = 0
		}
		drifted = true
		// Bypass optimistic fence deliberately to reproduce an out-of-order overwrite skew.
		if err := r.store.UpsertLedgerRow(ctx, "modern_ledger", stale, false); err != nil {
			return WriteOutcome{}, err
		}
	default:
		if err := r.store.UpsertLedgerRow(ctx, "modern_ledger", row, true); err != nil {
			return WriteOutcome{}, err
		}
	}

	_ = r.store.RecordDualWriteEvent(ctx, store.DualWriteEvent{
		IdempotencyKey: req.IdempotencyKey,
		FaultInjected:  req.FaultMode,
		LegacyOK:       legOK,
		ModernOK:       modOK,
		Drifted:        drifted,
	})
	return WriteOutcome{
		IdempotencyKey: req.IdempotencyKey,
		LegacyOK:       legOK,
		ModernOK:       modOK,
		Drifted:        drifted,
		FaultMode:      req.FaultMode,
	}, nil
}

// SimulateBatch generates a realistic cohort of dual-write ledger mutations with controlled
// fault injection so operators can practice row-level reconciliation and repair.
func (r *Reconciler) SimulateBatch(ctx context.Context, count int, injectFaults bool, seed int64) (int, int, error) {
	if count <= 0 {
		count = 20
	}
	if count > 200 {
		count = 200
	}
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	rng := rand.New(rand.NewSource(seed))
	currencies := []string{"USD", "EUR", "GBP", "CAD"}
	faults := []string{"drop_modern", "amount_skew_modern", "stale_version_modern", "orphan_modern"}
	driftedCount := 0

	for i := 0; i < count; i++ {
		fault := ""
		if injectFaults && i%5 == 2 {
			fault = faults[(i/5)%len(faults)]
		}
		req := WriteRequest{
			IdempotencyKey: fmt.Sprintf("idem-%05d-%03d", seed%100000, i+1),
			CustomerID:     fmt.Sprintf("cust-%d", 1000+rng.Intn(40)),
			AmountCents:    int64(1500 + rng.Intn(48500)),
			Currency:       currencies[rng.Intn(len(currencies))],
			Version:        int64(1 + rng.Intn(3)),
			Status:         "settled",
			FaultMode:      fault,
		}
		out, err := r.ExecuteDualWrite(ctx, req)
		if err != nil {
			return i, driftedCount, err
		}
		if out.Drifted {
			driftedCount++
		}
	}
	return count, driftedCount, nil
}

type RepairResult struct {
	Direction string `json:"direction"`
	Repaired  int    `json:"repaired"`
	Deleted   int    `json:"deleted"`
}

// Repair reconciles drifted rows idempotently from source-of-truth to target ledger.
// direction="legacy_to_modern" during forward rollout; "modern_to_legacy" during reverse_shadow.
func (r *Reconciler) Repair(ctx context.Context, direction string, keys []string) (RepairResult, error) {
	if direction != "modern_to_legacy" {
		direction = "legacy_to_modern"
	}
	rep, err := r.store.ReconcileLedgers(ctx)
	if err != nil {
		return RepairResult{Direction: direction}, err
	}
	filter := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		if k != "" {
			filter[k] = struct{}{}
		}
	}
	res := RepairResult{Direction: direction}

	for _, d := range rep.DriftedRows {
		if len(filter) > 0 {
			if _, ok := filter[d.IdempotencyKey]; !ok {
				continue
			}
		}
		if direction == "legacy_to_modern" {
			if d.Legacy != nil {
				if err := r.store.UpsertLedgerRow(ctx, "modern_ledger", *d.Legacy, false); err != nil {
					return res, err
				}
				res.Repaired++
			} else if d.Modern != nil {
				if err := r.store.DeleteLedgerRow(ctx, "modern_ledger", d.IdempotencyKey); err != nil {
					return res, err
				}
				res.Deleted++
			}
		} else {
			if d.Modern != nil {
				if err := r.store.UpsertLedgerRow(ctx, "legacy_ledger", *d.Modern, false); err != nil {
					return res, err
				}
				res.Repaired++
			} else if d.Legacy != nil {
				if err := r.store.DeleteLedgerRow(ctx, "legacy_ledger", d.IdempotencyKey); err != nil {
					return res, err
				}
				res.Deleted++
			}
		}
	}
	return res, nil
}
