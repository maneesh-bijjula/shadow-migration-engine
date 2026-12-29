package backfill

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

// TestSIGKILLCrashResumeIntegrity spawns a real child OS process to run 4 chunks (400/1000 rows),
// terminates it abruptly with SIGKILL, then resumes in a fresh process against the same SQLite WAL
// file and verifies exact integer-cent totals and roll-up SHA-256 checksums.
func TestSIGKILLCrashResumeIntegrity(t *testing.T) {
	if os.Getenv("BACKFILL_CRASH_CHILD") == "1" {
		dbPath := os.Getenv("BACKFILL_DB_PATH")
		ctx := context.Background()
		st, err := store.Open(ctx, "sqlite://"+dbPath)
		if err != nil {
			t.Fatalf("child open store: %v", err)
		}
		_, _ = st.MutateState(ctx, func(s *store.MigrationState) error {
			s.ParityFlags = engines.AllParityEnabled()
			return nil
		})
		w := NewWorker(st, metrics.NewRegistry())
		job, err := w.Run(ctx, 100, 4, "crash-child")
		if err != nil || job.ProcessedRows != 400 || job.Status != "paused" {
			t.Fatalf("child pause failed: job=%+v err=%v", job, err)
		}
		// Simulate hard process crash (no deferred close or WAL checkpoint).
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		return
	}

	dbPath := filepath.Join(t.TempDir(), "crash_resume.db")
	cmd := exec.Command(os.Args[0], "-test.run=^TestSIGKILLCrashResumeIntegrity$")
	cmd.Env = append(os.Environ(), "BACKFILL_CRASH_CHILD=1", "BACKFILL_DB_PATH="+dbPath)
	err := cmd.Run()
	if err == nil {
		t.Fatal("expected child process to terminate via SIGKILL")
	}

	// Recover in a fresh process/store handle and resume from persisted cursor.
	ctx := context.Background()
	st, err := store.Open(ctx, "sqlite://"+dbPath)
	if err != nil {
		t.Fatalf("recover store after SIGKILL: %v", err)
	}
	defer func() { _ = st.Close() }()

	before, err := st.GetLatestBackfillJob(ctx)
	if err != nil || before == nil || before.CursorSeq != 400 || before.Status != "paused" {
		t.Fatalf("expected persisted cursor=400 paused after SIGKILL, got job=%+v err=%v", before, err)
	}

	w := NewWorker(st, metrics.NewRegistry())
	after, err := w.Run(ctx, 100, 0, "recover-proc")
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if after.Status != "completed" || after.ProcessedRows != 1000 || after.MismatchedRows != 0 {
		t.Fatalf("expected clean completed backfill after SIGKILL recovery, got %+v", after)
	}
	if after.LegacySumCents != after.ModernSumCents || after.LegacySHA256 != after.ModernSHA256 {
		t.Fatalf("checksum mismatch after SIGKILL recovery: %+v", after)
	}
}
