package server_test

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/notify"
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
