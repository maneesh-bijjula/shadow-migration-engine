package server_test

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/proxy"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

func TestRingBasedCanaryPrecedence(t *testing.T) {
	st := store.MigrationState{
		Stage:           store.StageCanary5,
		CanaryPct:       5,
		CanaryAllowlist: []string{"beta-vip"},
		CanaryDenylist:  []string{"holdback-gov"},
		CanaryRegions:   []string{"US-EAST"},
	}

	if ok, reason := proxy.RouteDecision(st, "holdback-gov", "US-EAST"); ok || reason != "denylist_holdback" {
		t.Fatalf("expected denylist holdback, got ok=%v reason=%s", ok, reason)
	}
	if ok, reason := proxy.RouteDecision(st, "beta-vip", "EU-CENTRAL"); !ok || reason != "allowlist_ring" {
		t.Fatalf("expected allowlist override, got ok=%v reason=%s", ok, reason)
	}
	if ok, reason := proxy.RouteDecision(st, "random-user", "EU-CENTRAL"); ok || reason != "region_ring_excluded" {
		t.Fatalf("expected region ring exclusion, got ok=%v reason=%s", ok, reason)
	}

	// Shadow and breaker always force legacy regardless of allowlist.
	shadow := st
	shadow.Stage = store.StageShadow
	if ok, reason := proxy.RouteDecision(shadow, "beta-vip", "US-EAST"); ok || reason != "stage_shadow" {
		t.Fatalf("expected shadow override, got ok=%v reason=%s", ok, reason)
	}
	tripped := st
	tripped.BreakerTripped = true
	if ok, reason := proxy.RouteDecision(tripped, "beta-vip", "US-EAST"); ok || reason != "breaker_tripped" {
		t.Fatalf("expected breaker override, got ok=%v reason=%s", ok, reason)
	}
}

func TestWilsonScoreConfidenceBoundAndRecommendedN(t *testing.T) {
	// 0/20 clean requests has a wide 95% Wilson upper bound (~16.1%).
	u20 := store.WilsonUpperBoundPct(0, 20)
	if u20 < 15.0 || u20 > 17.5 {
		t.Fatalf("expected ~16.1%% Wilson upper bound for 0/20, got %.2f%%", u20)
	}
	recN := store.RecommendedCleanSampleSize(2.0)
	if recN < 185 || recN > 195 {
		t.Fatalf("expected recommended clean n ~189 for 2.0%% SLA, got %d", recN)
	}
	uRec := store.WilsonUpperBoundPct(0, int64(recN))
	if uRec > 2.0 {
		t.Fatalf("expected Wilson upper bound <= 2.0%% at n=%d, got %.2f%%", recN, uRec)
	}
}

func TestDualWriteReconciliationAndRepairLifecycle(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "dualwrite_v3.db")
	h, _, _ := setupTestServer(t, "sqlite://"+dbPath, "")

	sim := doJSON(t, h, http.MethodPost, "/api/dualwrite/simulate", map[string]any{"count": 20, "inject_faults": true, "seed": 42}, nil)
	if sim.Code != http.StatusOK {
		t.Fatalf("simulate failed: %d %s", sim.Code, sim.Body.String())
	}
	var simResp struct {
		Drifted int                        `json:"drifted"`
		Report  store.ReconciliationReport `json:"report"`
	}
	_ = json.Unmarshal(sim.Body.Bytes(), &simResp)
	if simResp.Drifted == 0 || len(simResp.Report.DriftedRows) == 0 {
		t.Fatalf("expected drifted rows after fault injection, got %+v", simResp)
	}

	rep := doJSON(t, h, http.MethodPost, "/api/dualwrite/repair", map[string]any{"direction": "legacy_to_modern"}, nil)
	if rep.Code != http.StatusOK {
		t.Fatalf("repair failed: %d %s", rep.Code, rep.Body.String())
	}
	after := doJSON(t, h, http.MethodGet, "/api/dualwrite/reconcile", nil, nil)
	var afterRep store.ReconciliationReport
	_ = json.Unmarshal(after.Body.Bytes(), &afterRep)
	if len(afterRep.DriftedRows) != 0 || afterRep.TotalDriftCents != 0 {
		t.Fatalf("expected 0 drifted rows after repair, got %+v", afterRep)
	}
}

func TestDiffyCalibrationAndGenericShadowProxy(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "calib_proxy_v3.db")
	h, _, _ := setupTestServer(t, "sqlite://"+dbPath, "")

	cal := doJSON(t, h, http.MethodPost, "/api/calibration/run", map[string]any{"count": 12}, nil)
	if cal.Code != http.StatusOK {
		t.Fatalf("calibration failed: %d %s", cal.Code, cal.Body.String())
	}
	var calRep diff.CalibrationReport
	_ = json.Unmarshal(cal.Body.Bytes(), &calRep)
	if len(calRep.SuggestedIgnorePaths) == 0 {
		t.Fatalf("expected volatile ignore paths discovered, got %+v", calRep)
	}
	if app := doJSON(t, h, http.MethodPost, "/api/calibration/apply", map[string]any{
		"ignore_paths":    calRep.SuggestedIgnorePaths,
		"unordered_paths": calRep.SuggestedUnorderedPaths,
	}, nil); app.Code != http.StatusOK {
		t.Fatalf("apply calibration failed: %d %s", app.Code, app.Body.String())
	}

	// Generic HTTP shadow proxy handles arbitrary JSON paths with X-Shadow-Ignore-Paths.
	px := doJSON(t, h, http.MethodPost, "/proxy/v1/orders", map[string]any{"order_id": "ord-999"}, map[string]string{
		"X-Shadow-Ignore-Paths": "$.computed_at,$.engine_version",
	})
	if px.Code != http.StatusOK || px.Header().Get("X-Shadow-Matched") != "false" {
		t.Fatalf("expected generic shadow diff detected, code=%d matched=%s body=%s", px.Code, px.Header().Get("X-Shadow-Matched"), px.Body.String())
	}
	logs := doJSON(t, h, http.MethodGet, "/api/proxy/logs", nil, nil)
	if logs.Code != http.StatusOK || !strings.Contains(logs.Body.String(), "/v1/orders") {
		t.Fatalf("expected generic shadow log recorded, got %d %s", logs.Code, logs.Body.String())
	}
}

func TestReverseShadowStatisticalGate(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "rev_shadow_v3.db")
	h, _, _ := setupTestServer(t, "sqlite://"+dbPath, "")

	doJSON(t, h, http.MethodPut, "/api/parity", engines.AllParityEnabled(), nil)
	doJSON(t, h, http.MethodPost, "/api/backfill/run", map[string]any{"chunk_size": 250, "max_chunks": 0}, nil)
	doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 30, "seed": 7}, nil)

	// 30 clean txns passes canary_5/canary_25/full_100, but MUST fail reverse_shadow Wilson 95% CI gate!
	if r := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "full_100"}, nil); r.Code != http.StatusOK {
		t.Fatalf("expected full_100 allowed, got %d: %s", r.Code, r.Body.String())
	}
	blocked := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "reverse_shadow"}, nil)
	if blocked.Code != http.StatusConflict || !strings.Contains(blocked.Body.String(), "Wilson 95%") {
		t.Fatalf("expected reverse_shadow blocked by Wilson 95%% gate, got %d: %s", blocked.Code, blocked.Body.String())
	}

	// Running 170 more clean txns (total 200) brings Wilson 95% upper bound below 2.0% -> unlocks reverse_shadow!
	doJSON(t, h, http.MethodPost, "/api/traffic/batch", map[string]any{"count": 170, "seed": 8}, nil)
	ok := doJSON(t, h, http.MethodPost, "/api/cutover/advance", map[string]any{"target_stage": "reverse_shadow"}, nil)
	if ok.Code != http.StatusOK {
		t.Fatalf("expected reverse_shadow unlocked at n=200 clean txns, got %d: %s", ok.Code, ok.Body.String())
	}
}
