package backfill

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

// ErrBackfillRunning prevents concurrent backfill jobs from racing on cursor/checksum state.
var ErrBackfillRunning = errors.New("backfill job is already running")

type Worker struct {
	store   *store.Store
	metrics *metrics.Registry
	runMu   sync.Mutex
}

func NewWorker(st *store.Store, reg *metrics.Registry) *Worker {
	return &Worker{store: st, metrics: reg}
}

// Reset clears backfill jobs and chunk checksums only when no backfill run holds runMu.
func (w *Worker) Reset(ctx context.Context) error {
	if !w.runMu.TryLock() {
		return ErrBackfillRunning
	}
	defer w.runMu.Unlock()
	return w.store.ResetBackfill(ctx)
}

// Run executes or resumes a chunked historical backfill, verifying exact integer-cent totals
// and canonical SHA-256 checksums per chunk and across the complete ledger.
// Setting maxChunks > 0 pauses cleanly after N chunks to demonstrate crash/resume durability.
func (w *Worker) Run(ctx context.Context, chunkSize int64, maxChunks int, actor string) (store.BackfillJob, error) {
	if !w.runMu.TryLock() {
		return store.BackfillJob{}, ErrBackfillRunning
	}
	defer w.runMu.Unlock()

	if chunkSize <= 0 || chunkSize > 500 {
		chunkSize = 100
	}
	t0 := time.Now()
	st, err := w.store.GetState(ctx)
	if err != nil {
		return store.BackfillJob{}, err
	}
	totalRows, err := w.store.CountHistoricalRecords(ctx)
	if err != nil {
		return store.BackfillJob{}, err
	}

	existing, err := w.store.GetLatestBackfillJob(ctx)
	if err != nil {
		return store.BackfillJob{}, err
	}

	var job store.BackfillJob
	if existing != nil && (existing.Status == "paused" || existing.Status == "running") {
		job = *existing
		job.Status = "running"
	} else {
		if err := w.store.ResetBackfill(ctx); err != nil {
			return store.BackfillJob{}, fmt.Errorf("reset previous backfill: %w", err)
		}
		job = store.BackfillJob{
			ID:        store.NewID("bf"),
			Status:    "running",
			TotalRows: totalRows,
			ChunkSize: chunkSize,
		}
	}
	initialCursor := job.CursorSeq
	if err := w.store.UpsertBackfillJob(ctx, job); err != nil {
		return job, err
	}

	chunksProcessed := 0
	for job.CursorSeq < totalRows {
		if err := ctx.Err(); err != nil {
			job.Status = "paused"
			break
		}
		if maxChunks > 0 && chunksProcessed >= maxChunks {
			job.Status = "paused"
			break
		}
		rows, err := w.store.FetchHistoricalChunk(ctx, job.CursorSeq, job.ChunkSize)
		if err != nil {
			return job, err
		}
		if len(rows) == 0 {
			break
		}

		chunkIdx := job.ProcessedRows / job.ChunkSize
		startSeq := rows[0].SeqID
		endSeq := rows[len(rows)-1].SeqID
		var legSum, modSum, mismatches int64
		legHash := sha256.New()
		modHash := sha256.New()

		for _, row := range rows {
			var req engines.QuoteRequest
			if err := json.Unmarshal([]byte(row.PayloadJSON), &req); err != nil {
				return job, fmt.Errorf("decode historical seq %d: %w", row.SeqID, err)
			}
			leg := engines.EvaluateLegacy(req)
			mod := engines.EvaluateModern(req, st.ParityFlags)
			cmp := diff.CompareResponses(leg, mod, st.Rules)

			legSum += leg.SettledUSDCents
			modSum += mod.SettledUSDCents
			fmt.Fprintf(legHash, "%d|%d|%d|%d\n", row.SeqID, leg.SubtotalCents, leg.TotalCents, leg.SettledUSDCents)
			fmt.Fprintf(modHash, "%d|%d|%d|%d\n", row.SeqID, mod.SubtotalCents, mod.TotalCents, mod.SettledUSDCents)

			job.ProcessedRows++
			if cmp.Matched {
				job.MatchedRows++
			} else {
				job.MismatchedRows++
				mismatches++
			}
		}

		legCheck := hex.EncodeToString(legHash.Sum(nil))[:16]
		modCheck := hex.EncodeToString(modHash.Sum(nil))[:16]
		chunkStatus := "match"
		if legSum != modSum || legCheck != modCheck || mismatches > 0 {
			chunkStatus = "drift"
		}

		if err := w.store.RecordBackfillChunk(ctx, store.BackfillChunk{
			JobID:          job.ID,
			ChunkIndex:     chunkIdx,
			StartSeq:       startSeq,
			EndSeq:         endSeq,
			RowCount:       int64(len(rows)),
			MismatchCount:  mismatches,
			LegacySumCents: legSum,
			ModernSumCents: modSum,
			LegacyChecksum: legCheck,
			ModernChecksum: modCheck,
			Status:         chunkStatus,
		}); err != nil {
			return job, err
		}

		job.CursorSeq = endSeq
		job.LegacySumCents += legSum
		job.ModernSumCents += modSum
		w.metrics.AddBackfillRows(int64(len(rows)))
		chunksProcessed++

		if err := w.store.UpsertBackfillJob(ctx, job); err != nil {
			return job, err
		}
	}

	// Compute deterministic full-job roll-up checksum from ordered chunk checksums.
	allChunks, err := w.store.ListBackfillChunks(ctx, job.ID)
	if err == nil {
		lh := sha256.New()
		mh := sha256.New()
		for _, ch := range allChunks {
			lh.Write([]byte(ch.LegacyChecksum + "\n"))
			mh.Write([]byte(ch.ModernChecksum + "\n"))
		}
		job.LegacySHA256 = hex.EncodeToString(lh.Sum(nil))[:24]
		job.ModernSHA256 = hex.EncodeToString(mh.Sum(nil))[:24]
	}

	if job.Status != "paused" {
		if job.LegacySumCents == job.ModernSumCents && job.LegacySHA256 == job.ModernSHA256 && job.MismatchedRows == 0 {
			job.Status = "completed"
		} else {
			job.Status = "failed_checksum"
		}
	}
	job.DurationMS += float64(time.Since(t0).Microseconds()) / 1000.0
	if err := w.store.UpsertBackfillJob(ctx, job); err != nil {
		return job, err
	}
	_ = w.store.AppendAudit(
		ctx,
		"backfill_"+job.Status,
		actor,
		fmt.Sprintf("cursor=%d", initialCursor),
		job.Status,
		fmt.Sprintf("Backfill %s: %d/%d rows, mismatches=%d, legacy_sha=%s, modern_sha=%s",
			job.ID, job.ProcessedRows, job.TotalRows, job.MismatchedRows, job.LegacySHA256, job.ModernSHA256),
	)
	return job, nil
}
