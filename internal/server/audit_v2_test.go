package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/proxy"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/testgen"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestExternalHTTPUpstreamsAndBackpressureDrops(t *testing.T) {
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		var req engines.QuoteRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		var resp engines.QuoteResponse
		switch r.URL.Host {
		case "legacy.internal":
			resp = engines.EvaluateLegacy(req)
		case "modern.internal":
			select {
			case <-time.After(80 * time.Millisecond):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			resp = engines.EvaluateModern(req, engines.ParityFlags{})
		default:
			return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("not found")), Header: make(http.Header)}, nil
		}
		raw, _ := json.Marshal(resp)
		h := make(http.Header)
		h.Set("Content-Type", "application/json")
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewReader(raw)),
			Header:     h,
		}, nil
	})

	dbPath := filepath.Join(t.TempDir(), "proxy_ext.db")
	st, err := store.Open(context.Background(), "sqlite://"+dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	cfg := config.Config{
		DatabaseURL:       "sqlite://" + dbPath,
		LegacyUpstreamURL: "http://legacy.internal",
		ModernUpstreamURL: "http://modern.internal",
		ShadowWorkers:     1,
		ShadowQueueSize:   1,
		ShadowTimeoutMS:   500,
		UpstreamTimeoutMS: 2000,
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	reg := metrics.NewRegistry()
	router := proxy.NewRouter(cfg, st, reg, logger)
	router.SetHTTPClient(&http.Client{Transport: transport})

	reqs := engines.GenerateTrafficBatch(12, 55)
	t0 := time.Now()
	for _, rq := range reqs {
		_, eng, err := router.HandleQuote(context.Background(), rq)
		if err != nil {
			t.Fatalf("external proxy call failed: %v", err)
		}
		if eng != "legacy" {
			t.Fatalf("expected legacy primary in shadow mode, got %s", eng)
		}
	}
	elapsed := time.Since(t0)
	if elapsed > 200*time.Millisecond {
		t.Fatalf("primary requests blocked on slow shadow upstream: took %v", elapsed)
	}

	router.Shutdown(context.Background())
	snap := reg.Snapshot()
	if snap["shadow_dropped"].(int64) == 0 {
		t.Fatalf("expected shadow drops under bounded queue backpressure, got snapshot=%+v", snap)
	}
}

func TestGeneratedGoTestParsesAndUniqueNames(t *testing.T) {
	req := engines.GenerateTrafficBatch(1, 3)[0]
	leg := engines.EvaluateLegacy(req)
	rqJSON, _ := json.Marshal(diff.RedactRequest(req))
	lgJSON, _ := json.Marshal(leg)

	c1 := testgen.GenerateGoRegressionTest("sig-aaaaaa111111", "Label A", "general_payload_drift", string(rqJSON), string(lgJSON))
	c2 := testgen.GenerateGoRegressionTest("sig-bbbbbb222222", "Label B", "general_payload_drift", string(rqJSON), string(lgJSON))
	if c1 == c2 || !strings.Contains(c1, "TestParity_GeneralPayloadDrift_aaaaaa") || !strings.Contains(c2, "TestParity_GeneralPayloadDrift_bbbbbb") {
		t.Fatal("expected unique function names per cluster signature")
	}
	fset := token.NewFileSet()
	if _, err := parser.ParseFile(fset, "parity_test.go", c1, parser.AllErrors); err != nil {
		t.Fatalf("generated Go test failed to parse: %v\n%s", err, c1)
	}
}

func TestQuoteValidationAndTZDataLoaded(t *testing.T) {
	loc, err := time.LoadLocation("America/Los_Angeles")
	if err != nil || loc == nil {
		t.Fatalf("IANA tzdata missing: %v", err)
	}

	dbPath := filepath.Join(t.TempDir(), "val.db")
	h, _, _ := setupTestServer(t, "sqlite://"+dbPath, "")
	bad := doJSON(t, h, http.MethodPost, "/v1/billing/quote", map[string]any{
		"customer_id": "c-1",
		"lines":       []map[string]any{{"sku": "X", "quantity": -2, "unit_price_cents": 100, "tax_rate_bps": 500}},
	}, nil)
	if bad.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on negative quantity, got %d", bad.Code)
	}

	// Verify exact int64 precision (>2^53) in generic JSON diff path.
	customRules := diff.DefaultRules()
	customRules.IgnorePaths = append(customRules.IgnorePaths, "$.custom_ignored")
	bigA := engines.QuoteResponse{TotalCents: 9007199254740993, SettledUSDCents: 9007199254740993}
	bigB := engines.QuoteResponse{TotalCents: 9007199254740992, SettledUSDCents: 9007199254740992}
	cmp := diff.CompareResponses(bigA, bigB, customRules)
	if cmp.Matched {
		t.Fatal("expected exact int64 mismatch beyond float64 2^53 precision")
	}
}
