package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/backfill"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/notify"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/proxy"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/server"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

func TestClusterReplayAndReevaluateAutoFixes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "replay_v2.db")
	h, _, _ := setupTestServer(t, "sqlite://"+dbPath, "")

	doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 100, "seed": 88}, nil)
	ovBefore := doJSON(t, h, http.MethodGet, "/api/overview", nil, nil)
	var before struct {
		Summary store.ShadowSummary `json:"summary"`
	}
	_ = json.Unmarshal(ovBefore.Body.Bytes(), &before)
	if before.Summary.OpenClusters == 0 {
		t.Fatal("expected open clusters before enabling parity flags")
	}

	// Converge parity flags and re-evaluate all open clusters without clearing the ledger.
	doJSON(t, h, http.MethodPut, "/api/parity", engines.AllParityEnabled(), nil)
	re := doJSON(t, h, http.MethodPost, "/api/clusters/reevaluate", nil, nil)
	if re.Code != http.StatusOK {
		t.Fatalf("reevaluate failed: %d %s", re.Code, re.Body.String())
	}
	var reResp struct {
		Checked   int `json:"checked"`
		Fixed     int `json:"fixed"`
		StillOpen int `json:"still_open"`
	}
	_ = json.Unmarshal(re.Body.Bytes(), &reResp)
	if reResp.Fixed != reResp.Checked || reResp.StillOpen != 0 {
		t.Fatalf("expected all open clusters fixed by replay, got %+v", reResp)
	}
}

func TestLatencySpikeTripsBreakerAndEmitsSignedWebhook(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "latency_v2.db")
	h, st, router := setupTestServer(t, "sqlite://"+dbPath, "")
	notifier := notify.NewDispatcher(config.Config{AlertWebhookSecret: "test-hmac-secret"}, st)
	router.SetNotifier(notifier)

	// Converge parity and enter canary_5 cleanly.
	doJSON(t, h, http.MethodPut, "/api/parity", engines.AllParityEnabled(), nil)
	doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 25, "seed": 12}, nil)
	if r := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "canary_5"}, nil); r.Code != http.StatusOK {
		t.Fatalf("expected canary_5 allowed, got %d: %s", r.Code, r.Body.String())
	}

	// Inject +80ms latency spike with 100% mathematically identical responses.
	slow := engines.AllParityEnabled()
	slow.InjectV2LatencyMS = 80
	doJSON(t, h, http.MethodPut, "/api/parity", slow, nil)
	br := doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 22, "seed": 33}, nil)
	var batchRes map[string]any
	_ = json.Unmarshal(br.Body.Bytes(), &batchRes)
	if batchRes["matched"].(float64) != 22 {
		t.Fatalf("expected 100%% mathematical match during latency test, got %+v", batchRes)
	}
	if batchRes["breaker_fired"] != true {
		t.Fatalf("expected latency SLA breach to trip breaker, got %+v", batchRes)
	}

	// Verify HMAC-SHA256 signed webhook delivery recorded.
	wh := doJSON(t, h, http.MethodGet, "/api/webhooks", nil, nil)
	var whResp struct {
		Items []store.WebhookDelivery `json:"items"`
	}
	_ = json.Unmarshal(wh.Body.Bytes(), &whResp)
	if len(whResp.Items) == 0 || whResp.Items[0].EventType != "circuit_breaker_trip" || !strings.HasPrefix(whResp.Items[0].SignatureSHA256, "sha256=") {
		t.Fatalf("expected signed circuit_breaker_trip webhook, got %+v", whResp.Items)
	}
}

func TestAnalyticsRegionalCurrencyAndLatencyPercentiles(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "analytics_v2.db")
	h, st, _ := setupTestServer(t, "sqlite://"+dbPath, "")
	if st.Dialect() != "sqlite" {
		t.Fatal("expected sqlite dialect")
	}
	doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 60, "seed": 19}, nil)
	aw := doJSON(t, h, http.MethodGet, "/api/analytics", nil, nil)
	if aw.Code != http.StatusOK {
		t.Fatalf("analytics failed: %d %s", aw.Code, aw.Body.String())
	}
	var snap store.AnalyticsSnapshot
	if err := json.Unmarshal(aw.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.ByRegion) == 0 || len(snap.ByCurrency) == 0 || len(snap.Series) == 0 {
		t.Fatalf("expected populated cohort analytics and series, got %+v", snap)
	}
	if _, err := st.GetAnalytics(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestTimestampLexicographicalOrderingAcrossSeconds(t *testing.T) {
	tWhole := time.Date(2026, 12, 29, 21, 0, 0, 0, time.UTC)
	tFrac := time.Date(2026, 12, 29, 21, 0, 0, 500_000_000, time.UTC)
	if !(store.FormatTS(tWhole) < store.FormatTS(tFrac)) {
		t.Fatalf("expected fixed-width whole second %q < fractional %q", store.FormatTS(tWhole), store.FormatTS(tFrac))
	}
}

func TestConcurrentTrafficBatchesAndValidation(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "race_v2.db")
	h, _, _ := setupTestServer(t, "sqlite://"+dbPath, "")

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 10}, nil)
			if res.Code != http.StatusOK {
				t.Errorf("concurrent batch failed: %d %s", res.Code, res.Body.String())
			}
		}()
	}
	wg.Wait()

	// Malformed backfill JSON must return 400.
	badBF := doJSON(t, h, http.MethodPost, "/api/backfill/run", "{not-json", nil)
	if badBF.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on malformed backfill JSON, got %d", badBF.Code)
	}
	// Out-of-range SLA rules must return 422 instead of silently ignoring.
	badRule := doJSON(t, h, http.MethodPut, "/api/rules", map[string]any{
		"rules":              map[string]any{"numeric_tolerance_cents": 0},
		"max_error_rate_pct": 150,
	}, nil)
	if badRule.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on invalid max_error_rate_pct, got %d: %s", badRule.Code, badRule.Body.String())
	}
}

type failingRoundTripper struct{}

func (failingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("modern upstream connection reset")
}

func TestErrorRateSLATripsBreakerWhenModernIsPrimary(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "err_sla_v2.db")
	st, err := store.Open(context.Background(), "sqlite://"+dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := config.Config{
		Port:              0,
		DatabaseURL:       "sqlite://" + dbPath,
		ModernUpstreamURL: "http://modern.internal",
		ShadowWorkers:     2,
		ShadowQueueSize:   64,
		ShadowTimeoutMS:   1000,
		UpstreamTimeoutMS: 1000,
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	reg := metrics.NewRegistry()
	notifier := notify.NewDispatcher(config.Config{AlertWebhookSecret: "err-secret"}, st)
	router := proxy.NewRouter(cfg, st, reg, logger)
	router.SetNotifier(notifier)
	t.Cleanup(func() { router.Shutdown(context.Background()) })
	bf := backfill.NewWorker(st, reg)
	srv := server.New(cfg, st, router, bf, reg, logger)
	srv.SetNotifier(notifier)
	h := srv.Handler()

	// Warm up 25 clean built-in comparisons so canary_5 gate passes (temporarily without external transport).
	_, _ = st.MutateState(context.Background(), func(s *store.MigrationState) error {
		s.ParityFlags = engines.AllParityEnabled()
		return nil
	})
	cfgNoExt := cfg
	cfgNoExt.ModernUpstreamURL = ""
	warmRouter := proxy.NewRouter(cfgNoExt, st, reg, logger)
	_, err = warmRouter.ExecuteBatchSync(context.Background(), engines.GenerateTrafficBatch(25, 42))
	warmRouter.Shutdown(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if r := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "canary_5"}, nil); r.Code != http.StatusOK {
		t.Fatalf("expected canary_5 promotion, got %d: %s", r.Code, r.Body.String())
	}

	// Switch to failing external modern upstream and run batch where modern serves canary customers.
	router.SetHTTPClient(&http.Client{Transport: failingRoundTripper{}})
	br := doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 20, "seed": 99}, nil)
	if br.Code != http.StatusOK {
		t.Fatalf("batch failed unexpectedly: %d %s", br.Code, br.Body.String())
	}
	var batchRes map[string]any
	_ = json.Unmarshal(br.Body.Bytes(), &batchRes)
	if batchRes["breaker_fired"] != true {
		t.Fatalf("expected modern error-rate SLA to trip breaker, got %+v", batchRes)
	}
	curState, err := st.GetState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !curState.BreakerTripped || !strings.Contains(curState.BreakerReason, "error rate") {
		t.Fatalf("expected error-rate breaker reason, got %+v", curState)
	}
}
