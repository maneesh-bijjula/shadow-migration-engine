package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/backfill"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/dualwrite"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/notify"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/proxy"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/server"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Load()

	bootCtx, bootCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer bootCancel()

	st, err := store.Open(bootCtx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("store_open_failed", "error", err.Error())
		os.Exit(1)
	}
	defer func() { _ = st.Close() }()

	reg := metrics.NewRegistry()
	if cfg.AlertWebhookURL != "" && cfg.AlertWebhookSecret == "migration-alert-hmac-secret" {
		logger.Warn("default_webhook_secret_in_use", "target_url", cfg.AlertWebhookURL, "hint", "set ALERT_WEBHOOK_SECRET in production")
	}
	notifier := notify.NewDispatcher(cfg, st)
	router := proxy.NewRouter(cfg, st, reg, logger)
	router.SetNotifier(notifier)
	bf := backfill.NewWorker(st, reg)

	// Seed an initial live shadow cohort on empty DB so recruiters land directly on active diff clusters.
	if cfg.SeedDemoTraffic {
		if sum, err := st.GetShadowSummary(bootCtx, 20); err == nil && sum.TotalExecutions == 0 {
			seedBatch := engines.GenerateTrafficBatch(120, 20261229)
			if res, err := router.ExecuteBatchSync(bootCtx, seedBatch); err == nil {
				_ = st.AppendAudit(
					bootCtx,
					"seed_shadow_batch",
					"platform-bootstrap",
					"empty",
					"120 txns",
					fmt.Sprintf("Seeded initial live shadow cohort (matched=%v, mismatched=%v).", res["matched"], res["mismatched"]),
				)
			}
		}
		if rep, err := st.ReconcileLedgers(bootCtx); err == nil && rep.TotalLegacy == 0 && rep.TotalModern == 0 {
			rec := dualwrite.NewReconciler(st)
			_, _, _ = rec.SimulateBatch(bootCtx, 15, true, 20261229)
		}
	}

	srv := server.New(cfg, st, router, bf, reg, logger)
	srv.SetNotifier(notifier)

	httpSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("server_starting", "port", cfg.Port, "db_dialect", st.Dialect())
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-sigCh:
		logger.Info("shutdown_signal", "signal", sig.String())
	case err := <-errCh:
		logger.Error("server_failed", "error", err.Error())
		os.Exit(1)
	}

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	_ = httpSrv.Shutdown(shutCtx)
	router.Shutdown(shutCtx)
	logger.Info("shutdown_complete")
}
