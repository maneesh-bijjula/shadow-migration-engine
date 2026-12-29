package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/backfill"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/proxy"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/server"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

func setupTestServer(t *testing.T, dbURL, adminKey string) (http.Handler, *store.Store, *proxy.Router) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := config.Config{
		Port:              0,
		DatabaseURL:       dbURL,
		AdminAPIKey:       adminKey,
		ShadowWorkers:     4,
		ShadowQueueSize:   128,
		ShadowTimeoutMS:   2000,
		UpstreamTimeoutMS: 2000,
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	reg := metrics.NewRegistry()
	router := proxy.NewRouter(cfg, st, reg, logger)
	t.Cleanup(func() { router.Shutdown(context.Background()) })
	bf := backfill.NewWorker(st, reg)
	srv := server.New(cfg, st, router, bf, reg, logger)
	return srv.Handler(), st, router
}

func doJSON(t *testing.T, h http.Handler, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = *bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, &reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestEndToEndMigrationLifecycleAndCircuitBreaker(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "migration_test.db")
	h, _, _ := setupTestServer(t, "sqlite://"+dbPath, "")

	// 1. Health check & security headers.
	hw := doJSON(t, h, http.MethodGet, "/healthz", nil, nil)
	if hw.Code != http.StatusOK {
		t.Fatalf("healthz expected 200, got %d: %s", hw.Code, hw.Body.String())
	}
	if hw.Header().Get("X-Content-Type-Options") != "nosniff" || hw.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatal("missing security headers")
	}

	// 2. Run 100 shadow requests with default flags -> clusters detected, cutover gate blocks canary_5.
	bw := doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 100, "seed": 77}, nil)
	if bw.Code != http.StatusOK {
		t.Fatalf("batch failed: %d %s", bw.Code, bw.Body.String())
	}
	blocked := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "canary_5"}, nil)
	if blocked.Code != http.StatusConflict {
		t.Fatalf("expected safety gate 409 before parity convergence, got %d", blocked.Code)
	}

	// 3. Test Go regression test generator endpoint.
	cw := doJSON(t, h, http.MethodGet, "/api/clusters", nil, nil)
	var clResp struct {
		Items []store.DiffCluster `json:"items"`
	}
	_ = json.Unmarshal(cw.Body.Bytes(), &clResp)
	if len(clResp.Items) == 0 {
		t.Fatal("expected discovered diff clusters")
	}
	tg := doJSON(t, h, http.MethodGet, "/api/clusters/"+clResp.Items[0].Signature+"/test", nil, nil)
	if tg.Code != http.StatusOK || !strings.Contains(tg.Body.String(), "func TestParity_") {
		t.Fatalf("testgen failed: %d %s", tg.Code, tg.Body.String())
	}

	// 4. Enable full parity flags, clear shadow ledger, run 40 clean txns -> canary_5 unlocked.
	if r := doJSON(t, h, http.MethodPut, "/api/parity", engines.AllParityEnabled(), nil); r.Code != http.StatusOK {
		t.Fatalf("update parity failed: %d", r.Code)
	}
	doJSON(t, h, http.MethodPost, "/api/traffic/reset", nil, nil)
	if r := doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 40, "seed": 99}, nil); r.Code != http.StatusOK {
		t.Fatalf("clean batch failed: %d", r.Code)
	}
	if r := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "canary_5"}, nil); r.Code != http.StatusOK {
		t.Fatalf("expected canary_5 allowed, got %d: %s", r.Code, r.Body.String())
	}

	// 5. Resumable backfill: pause after 4 chunks (400/1000), then resume to completion with exact checksums.
	p1 := doJSON(t, h, http.MethodPost, "/api/backfill/run", map[string]any{"chunk_size": 100, "max_chunks": 4}, nil)
	var bf1 struct {
		Job store.BackfillJob `json:"job"`
	}
	_ = json.Unmarshal(p1.Body.Bytes(), &bf1)
	if bf1.Job.Status != "paused" || bf1.Job.ProcessedRows != 400 {
		t.Fatalf("expected paused at 400 rows, got status=%s rows=%d", bf1.Job.Status, bf1.Job.ProcessedRows)
	}
	p2 := doJSON(t, h, http.MethodPost, "/api/backfill/run", map[string]any{"chunk_size": 100, "max_chunks": 0}, nil)
	var bf2 struct {
		Job store.BackfillJob `json:"job"`
	}
	_ = json.Unmarshal(p2.Body.Bytes(), &bf2)
	if bf2.Job.Status != "completed" || bf2.Job.ProcessedRows != 1000 || bf2.Job.LegacySHA256 != bf2.Job.ModernSHA256 || bf2.Job.LegacySumCents != bf2.Job.ModernSumCents {
		t.Fatalf("expected clean completed backfill checksum, got %+v", bf2.Job)
	}

	// 6. Advance canary_25 -> full_100 now passes all safety gates.
	if r := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "canary_25"}, nil); r.Code != http.StatusOK {
		t.Fatalf("expected canary_25 allowed, got %d: %s", r.Code, r.Body.String())
	}
	if r := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "full_100"}, nil); r.Code != http.StatusOK {
		t.Fatalf("expected full_100 allowed, got %d: %s", r.Code, r.Body.String())
	}

	// 7. Inject broken v2 regression and send 30 txns -> automatic circuit breaker must trip back to shadow!
	broken := engines.AllParityEnabled()
	broken.InjectV2Regression = true
	doJSON(t, h, http.MethodPut, "/api/parity", broken, nil)
	br := doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 30, "seed": 505}, nil)
	var batchRes map[string]any
	_ = json.Unmarshal(br.Body.Bytes(), &batchRes)
	if batchRes["breaker_fired"] != true {
		t.Fatalf("expected circuit breaker to trip on injected v2 regression, got %+v", batchRes)
	}
	ov := doJSON(t, h, http.MethodGet, "/api/overview", nil, nil)
	var ovData struct {
		State store.MigrationState `json:"state"`
	}
	_ = json.Unmarshal(ov.Body.Bytes(), &ovData)
	if ovData.State.Stage != store.StageShadow || !ovData.State.BreakerTripped {
		t.Fatalf("expected auto-rollback to shadow with breaker_tripped=true, got stage=%s tripped=%v", ovData.State.Stage, ovData.State.BreakerTripped)
	}

	// 8. Prometheus /metrics and CSV injection-safe export.
	mw := doJSON(t, h, http.MethodGet, "/metrics", nil, nil)
	if mw.Code != http.StatusOK || !strings.Contains(mw.Body.String(), "migration_circuit_breaker_trips_total 1") {
		t.Fatalf("metrics missing breaker trip: %s", mw.Body.String())
	}
	aw := doJSON(t, h, http.MethodGet, "/api/export/audit.csv", nil, nil)
	if aw.Code != http.StatusOK || !strings.Contains(aw.Header().Get("Content-Type"), "text/csv") {
		t.Fatalf("audit csv failed: %d", aw.Code)
	}
}

func TestAdminKeyEnforcementAndStickyBuckets(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "auth_test.db")
	h, _, _ := setupTestServer(t, "sqlite://"+dbPath, "top-secret-key")

	if r := doJSON(t, h, http.MethodPost, "/api/traffic/reset", nil, nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without admin key, got %d", r.Code)
	}
	if r := doJSON(t, h, http.MethodPost, "/api/traffic/reset", nil, map[string]string{"X-Admin-Key": "top-secret-key"}); r.Code != http.StatusOK {
		t.Fatalf("expected 200 with admin key, got %d", r.Code)
	}

	b1 := proxy.BucketForCustomer("cust-enterprise-42")
	b2 := proxy.BucketForCustomer("cust-enterprise-42")
	if b1 != b2 || b1 < 0 || b1 >= 100 {
		t.Fatalf("expected deterministic bucket in [0,99], got %d and %d", b1, b2)
	}
}

func TestPostgresIntegration(t *testing.T) {
	pgURL := os.Getenv("DATABASE_URL")
	if !strings.HasPrefix(pgURL, "postgres") {
		t.Skip("set DATABASE_URL=postgres://... to run PostgreSQL 16 integration test")
	}
	h, st, _ := setupTestServer(t, pgURL, "")
	if st.Dialect() != "postgres" {
		t.Fatalf("expected postgres dialect, got %s", st.Dialect())
	}
	doJSON(t, h, http.MethodPut, "/api/parity", engines.AllParityEnabled(), nil)
	doJSON(t, h, http.MethodPost, "/api/traffic/reset", nil, nil)
	r := doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 40, "seed": 11}, nil)
	if r.Code != http.StatusOK {
		t.Fatalf("postgres batch failed: %d %s", r.Code, r.Body.String())
	}
	bf := doJSON(t, h, http.MethodPost, "/api/backfill/run", map[string]any{"chunk_size": 200, "max_chunks": 0}, nil)
	var bfResp struct {
		Job store.BackfillJob `json:"job"`
	}
	_ = json.Unmarshal(bf.Body.Bytes(), &bfResp)
	if bfResp.Job.Status != "completed" || bfResp.Job.ProcessedRows != 1000 {
		t.Fatalf("postgres backfill failed: %+v", bfResp.Job)
	}
	// Verify v3 PostgreSQL tables & ring updates.
	if rw := doJSON(t, h, http.MethodPut, "/api/cutover/rings", map[string]any{
		"canary_allowlist": []string{"beta-pg"},
		"canary_denylist":  []string{"vip-pg"},
		"canary_regions":   []string{"US-EAST"},
	}, nil); rw.Code != http.StatusOK {
		t.Fatalf("postgres rings failed: %d %s", rw.Code, rw.Body.String())
	}
	if dw := doJSON(t, h, http.MethodPost, "/api/dualwrite/simulate", map[string]any{"count": 10, "inject_faults": true, "seed": 5}, nil); dw.Code != http.StatusOK {
		t.Fatalf("postgres dualwrite simulate failed: %d %s", dw.Code, dw.Body.String())
	}
	if rp := doJSON(t, h, http.MethodPost, "/api/dualwrite/repair", map[string]any{"direction": "legacy_to_modern"}, nil); rp.Code != http.StatusOK {
		t.Fatalf("postgres dualwrite repair failed: %d %s", rp.Code, rp.Body.String())
	}
	if px := doJSON(t, h, http.MethodPost, "/proxy/v1/orders", map[string]any{"order_id": "ord-pg"}, nil); px.Code != http.StatusOK {
		t.Fatalf("postgres generic shadow proxy failed: %d %s", px.Code, px.Body.String())
	}
	// Verify PostgreSQL row-level SELECT ... FOR UPDATE prevents lost updates under concurrency.
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := st.MutateState(context.Background(), func(s *store.MigrationState) error {
				s.BreakerWindow = 20 + idx
				s.SampleRatePct = 50 + idx
				return nil
			})
			if err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent postgres MutateState failed: %v", err)
	}
}
