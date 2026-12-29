package server

import (
	"crypto/hmac"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/backfill"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/dualwrite"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/notify"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/proxy"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/testgen"
)

type Server struct {
	cfg         config.Config
	store       *store.Store
	router      *proxy.Router
	backfill    *backfill.Worker
	reconciler  *dualwrite.Reconciler
	metrics     *metrics.Registry
	notifier    *notify.Dispatcher
	proxyClient *http.Client
	logger      *slog.Logger
	handler     http.Handler
	batchSeq    atomic.Int64
}

func New(cfg config.Config, st *store.Store, router *proxy.Router, bf *backfill.Worker, reg *metrics.Registry, logger *slog.Logger) *Server {
	s := &Server{
		cfg:        cfg,
		store:      st,
		router:     router,
		backfill:   bf,
		reconciler: dualwrite.NewReconciler(st),
		metrics:    reg,
		proxyClient: &http.Client{
			Timeout: time.Duration(cfg.UpstreamTimeoutMS) * time.Millisecond,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		logger: logger,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("POST /v1/billing/quote", s.handleQuote)

	mux.HandleFunc("GET /api/overview", s.handleOverview)
	mux.HandleFunc("POST /api/traffic/batch", s.requireAdmin(s.handleTrafficBatch))
	mux.HandleFunc("POST /api/traffic/reset", s.requireAdmin(s.handleTrafficReset))
	mux.HandleFunc("GET /api/clusters", s.handleClusters)
	mux.HandleFunc("POST /api/clusters/reevaluate", s.requireAdmin(s.handleReevaluateAllClusters))
	mux.HandleFunc("POST /api/clusters/{sig}/status", s.requireAdmin(s.handleClusterStatus))
	mux.HandleFunc("POST /api/clusters/{sig}/replay", s.requireAdmin(s.handleClusterReplay))
	mux.HandleFunc("GET /api/clusters/{sig}/test", s.handleClusterTestGen)

	mux.HandleFunc("GET /api/analytics", s.handleAnalytics)
	mux.HandleFunc("GET /api/webhooks", s.handleWebhooks)

	mux.HandleFunc("PUT /api/parity", s.requireAdmin(s.handleUpdateParity))
	mux.HandleFunc("PUT /api/rules", s.requireAdmin(s.handleUpdateRules))
	mux.HandleFunc("POST /api/cutover/advance", s.requireAdmin(s.handleCutoverAdvance))
	mux.HandleFunc("POST /api/cutover/rollback", s.requireAdmin(s.handleCutoverRollback))
	mux.HandleFunc("POST /api/cutover/clear-breaker", s.requireAdmin(s.handleClearBreaker))

	mux.HandleFunc("GET /api/backfill", s.handleGetBackfill)
	mux.HandleFunc("POST /api/backfill/run", s.requireAdmin(s.handleRunBackfill))
	mux.HandleFunc("POST /api/backfill/reset", s.requireAdmin(s.handleResetBackfill))

	mux.HandleFunc("GET /api/audit", s.handleAudit)
	mux.HandleFunc("GET /api/export/audit.csv", s.handleAuditCSV)

	s.registerV3Routes(mux)

	webDist := findWebDist()
	if webDist != "" {
		fs := http.FileServer(http.Dir(webDist))
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/api/") || strings.HasPrefix(r.URL.Path, "/v1/") {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
				return
			}
			clean := filepath.Clean(strings.TrimPrefix(r.URL.Path, "/"))
			target := filepath.Join(webDist, clean)
			absRoot, _ := filepath.Abs(webDist)
			absTarget, _ := filepath.Abs(target)
			if clean != "." && strings.HasPrefix(absTarget, absRoot+string(os.PathSeparator)) {
				if info, err := os.Stat(absTarget); err == nil && !info.IsDir() {
					fs.ServeHTTP(w, r)
					return
				}
			}
			http.ServeFile(w, r, filepath.Join(webDist, "index.html"))
		})
	}

	s.handler = s.withMiddleware(mux)
	return s
}

func (s *Server) Handler() http.Handler { return s.handler }

func (s *Server) SetNotifier(n *notify.Dispatcher) {
	s.notifier = n
}

func (s *Server) withMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := strings.TrimSpace(r.Header.Get("X-Request-Id"))
		if reqID == "" {
			reqID = store.NewID("req")
		}
		if len(reqID) > 64 {
			reqID = reqID[:64]
		}
		w.Header().Set("X-Request-Id", reqID)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")

		if len(s.cfg.AllowedOrigins) > 0 {
			origin := r.Header.Get("Origin")
			for _, allowed := range s.cfg.AllowedOrigins {
				if allowed == origin {
					w.Header().Set("Access-Control-Allow-Origin", origin)
					w.Header().Set("Access-Control-Allow-Methods", "GET,POST,PUT,OPTIONS")
					w.Header().Set("Access-Control-Allow-Headers", "Content-Type,Authorization,X-Admin-Key,X-Actor-Name,X-Request-Id")
					break
				}
			}
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		t0 := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		if s.logger != nil && !strings.HasPrefix(r.URL.Path, "/assets/") && r.URL.Path != "/metrics" {
			s.logger.Info("http_request",
				"request_id", reqID,
				"method", r.Method,
				"path", r.URL.Path,
				"status", sw.status,
				"duration_ms", float64(time.Since(t0).Microseconds())/1000.0,
			)
		}
	})
}

func (s *Server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AdminAPIKey != "" {
			presented := strings.TrimSpace(r.Header.Get("X-Admin-Key"))
			if presented == "" {
				auth := strings.TrimSpace(r.Header.Get("Authorization"))
				if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
					presented = strings.TrimSpace(auth[7:])
				}
			}
			if presented == "" || !hmac.Equal([]byte(presented), []byte(s.cfg.AdminAPIKey)) {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "valid admin API key required"})
				return
			}
		}
		next(w, r)
	}
}

func actorFrom(r *http.Request) string {
	if a := strings.TrimSpace(r.Header.Get("X-Actor-Name")); a != "" {
		if len(a) > 80 {
			return a[:80]
		}
		return a
	}
	return "migration-operator"
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unhealthy", "error": err.Error()})
		return
	}
	mode := "builtin-billing-engines"
	if s.cfg.LegacyUpstreamURL != "" || s.cfg.ModernUpstreamURL != "" {
		mode = "external-http-upstreams"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":      "ok",
		"version":     "3.0.0",
		"db_dialect":  s.store.Dialect(),
		"proxy_mode":  mode,
		"admin_gated": s.cfg.AdminAPIKey != "",
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(s.metrics.RenderPrometheus()))
}

func (s *Server) handleQuote(w http.ResponseWriter, r *http.Request) {
	var req engines.QuoteRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid quote JSON: " + err.Error()})
		return
	}
	if req.CustomerID == "" {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "customer_id is required"})
		return
	}
	if len(req.Lines) == 0 {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "at least one line item is required"})
		return
	}
	for _, ln := range req.Lines {
		if ln.Quantity <= 0 || ln.UnitPriceCents < 0 || ln.TaxRateBPS < 0 {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "line quantity must be > 0 and prices/tax rates must be >= 0"})
			return
		}
	}
	resp, engine, err := s.router.HandleQuote(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("X-Served-By-Engine", engine)
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	st, err := s.store.GetState(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	sum, err := s.store.GetShadowSummary(r.Context(), st.BreakerWindow)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	recent, err := s.store.ListRecentShadow(r.Context(), 40)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	job, err := s.store.GetLatestBackfillJob(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	matchRate := 100.0
	if sum.TotalExecutions > 0 {
		matchRate = (float64(sum.MatchedCount) / float64(sum.TotalExecutions)) * 100.0
	}
	recentMismatchRate := 0.0
	if sum.RecentTotal > 0 {
		recentMismatchRate = (float64(sum.RecentMismatched) / float64(sum.RecentTotal)) * 100.0
	}

	wilsonUpper := store.WilsonUpperBoundPct(sum.MismatchedCount, sum.TotalExecutions)
	recommendedN := store.RecommendedCleanSampleSize(st.MaxMismatchRatePct)

	writeJSON(w, http.StatusOK, map[string]any{
		"state":                 st,
		"db_dialect":            s.store.Dialect(),
		"summary":               sum,
		"match_rate_pct":        matchRate,
		"recent_mismatch_pct":   recentMismatchRate,
		"wilson_95_upper_pct":   wilsonUpper,
		"stat_recommended_n":    recommendedN,
		"recent_executions":     recent,
		"backfill":              job,
		"metrics_snapshot":      s.metrics.Snapshot(),
		"cutover_gate_blockers": evaluateGateBlockers(st, sum, job),
	})
}

func evaluateGateBlockers(st store.MigrationState, sum store.ShadowSummary, job *store.BackfillJob) map[string][]string {
	blockers := map[string][]string{
		store.StageCanary5:       {},
		store.StageCanary25:      {},
		store.StageFull100:       {},
		store.StageReverseShadow: {},
	}
	recentPct := 0.0
	if sum.RecentTotal > 0 {
		recentPct = (float64(sum.RecentMismatched) / float64(sum.RecentTotal)) * 100.0
	}
	bfOK := job != nil && job.Status == "completed" && job.LegacySumCents == job.ModernSumCents && job.LegacySHA256 == job.ModernSHA256
	wilsonUpper := store.WilsonUpperBoundPct(sum.MismatchedCount, sum.TotalExecutions)
	recN := store.RecommendedCleanSampleSize(st.MaxMismatchRatePct)

	if st.BreakerTripped {
		msg := "Circuit breaker is tripped — clear breaker before advancing."
		blockers[store.StageCanary5] = append(blockers[store.StageCanary5], msg)
		blockers[store.StageCanary25] = append(blockers[store.StageCanary25], msg)
		blockers[store.StageFull100] = append(blockers[store.StageFull100], msg)
		blockers[store.StageReverseShadow] = append(blockers[store.StageReverseShadow], msg)
	}
	if sum.TotalExecutions < 20 {
		blockers[store.StageCanary5] = append(blockers[store.StageCanary5], fmt.Sprintf("Need at least 20 shadow executions (have %d).", sum.TotalExecutions))
	}
	if sum.RecentTotal > 0 && recentPct > st.MaxMismatchRatePct {
		msg := fmt.Sprintf("Recent mismatch rate %.1f%% exceeds SLA %.1f%%.", recentPct, st.MaxMismatchRatePct)
		blockers[store.StageCanary5] = append(blockers[store.StageCanary5], msg)
		blockers[store.StageCanary25] = append(blockers[store.StageCanary25], msg)
		blockers[store.StageFull100] = append(blockers[store.StageFull100], msg)
		blockers[store.StageReverseShadow] = append(blockers[store.StageReverseShadow], msg)
	}
	if !bfOK {
		msg := "Historical backfill checksum must complete with 0 drift (legacy == modern)."
		blockers[store.StageCanary25] = append(blockers[store.StageCanary25], msg)
		blockers[store.StageFull100] = append(blockers[store.StageFull100], msg)
		blockers[store.StageReverseShadow] = append(blockers[store.StageReverseShadow], msg)
	}
	if sum.OpenClusters > 0 {
		msg := fmt.Sprintf("%d open mismatch cluster(s) must be fixed or accepted.", sum.OpenClusters)
		blockers[store.StageFull100] = append(blockers[store.StageFull100], msg)
		blockers[store.StageReverseShadow] = append(blockers[store.StageReverseShadow], msg)
	}
	if wilsonUpper > st.MaxMismatchRatePct {
		blockers[store.StageReverseShadow] = append(blockers[store.StageReverseShadow],
			fmt.Sprintf("Wilson 95%% CI upper bound %.2f%% exceeds %.1f%% SLA (need ~%d clean txns).", wilsonUpper, st.MaxMismatchRatePct, recN))
	}
	return blockers
}

func (s *Server) handleTrafficBatch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Count int   `json:"count"`
		Seed  int64 `json:"seed"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid batch JSON"})
		return
	}
	if body.Count <= 0 {
		body.Count = 100
	}
	if body.Count > 500 {
		body.Count = 500
	}
	if body.Seed == 0 {
		seq := s.batchSeq.Add(1)
		body.Seed = time.Now().UnixNano()%100000 + seq*997
	}
	reqs := engines.GenerateTrafficBatch(body.Count, body.Seed)
	res, err := s.router.ExecuteBatchSync(r.Context(), reqs)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "traffic_batch", actorFrom(r), "", fmt.Sprintf("%d txns", body.Count),
		fmt.Sprintf("Executed %d shadow requests (matched=%v, mismatched=%v, breaker_fired=%v).",
			body.Count, res["matched"], res["mismatched"], res["breaker_fired"]))
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleTrafficReset(w http.ResponseWriter, r *http.Request) {
	if err := s.store.ResetShadowData(r.Context()); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "traffic_reset", actorFrom(r), "", "empty", "Cleared shadow execution ledger and diff clusters.")
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

func (s *Server) handleClusters(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListClusters(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleClusterStatus(w http.ResponseWriter, r *http.Request) {
	sig := r.PathValue("sig")
	var body struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return
	}
	if body.Status != "open" && body.Status != "accepted" && body.Status != "fixed" {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "status must be open, accepted, or fixed"})
		return
	}
	if err := s.store.SetClusterStatus(r.Context(), sig, body.Status); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "cluster not found"})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "cluster_status", actorFrom(r), sig, body.Status, fmt.Sprintf("Marked cluster %s as %s.", sig, body.Status))
	writeJSON(w, http.StatusOK, map[string]string{"signature": sig, "status": body.Status})
}

func (s *Server) handleClusterTestGen(w http.ResponseWriter, r *http.Request) {
	sig := r.PathValue("sig")
	c, err := s.store.GetCluster(r.Context(), sig)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if c == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "cluster not found"})
		return
	}
	code := testgen.GenerateGoRegressionTest(c.Signature, c.Label, c.Category, c.SampleReqJSON, c.SampleLegacy)
	writeJSON(w, http.StatusOK, map[string]string{
		"signature": c.Signature,
		"filename":  fmt.Sprintf("parity_%s_test.go", strings.ReplaceAll(c.Category, "-", "_")),
		"code":      code,
	})
}

func (s *Server) handleClusterReplay(w http.ResponseWriter, r *http.Request) {
	sig := r.PathValue("sig")
	c, err := s.store.GetCluster(r.Context(), sig)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if c == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "cluster not found"})
		return
	}
	st, err := s.store.GetState(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	var req engines.QuoteRequest
	var expectedLegacy engines.QuoteResponse
	if err := json.Unmarshal([]byte(c.SampleReqJSON), &req); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "corrupt sample request JSON"})
		return
	}
	if err := json.Unmarshal([]byte(c.SampleLegacy), &expectedLegacy); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "corrupt sample legacy JSON"})
		return
	}
	gotModern, err := s.router.EvaluateModern(r.Context(), req, st.ParityFlags)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "modern replay failed: " + err.Error()})
		return
	}
	cmp := diff.CompareResponses(expectedLegacy, gotModern, st.Rules)
	newStatus := c.Status
	if cmp.Matched && c.Status == "open" {
		if err := s.store.SetClusterStatus(r.Context(), sig, "fixed"); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		newStatus = "fixed"
		_ = s.store.AppendAudit(r.Context(), "cluster_auto_fixed", actorFrom(r), "open", "fixed", fmt.Sprintf("Replay of %s matched under current parity flags.", sig))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"signature":   sig,
		"matched":     cmp.Matched,
		"status":      newStatus,
		"field_diffs": cmp.FieldDiffs,
	})
}

func (s *Server) handleReevaluateAllClusters(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListClusters(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	st, err := s.store.GetState(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	checked := 0
	fixed := 0
	evalErrs := 0
	for _, c := range items {
		if c.Status != "open" {
			continue
		}
		var req engines.QuoteRequest
		var expectedLegacy engines.QuoteResponse
		if json.Unmarshal([]byte(c.SampleReqJSON), &req) != nil || json.Unmarshal([]byte(c.SampleLegacy), &expectedLegacy) != nil {
			continue
		}
		checked++
		gotModern, err := s.router.EvaluateModern(r.Context(), req, st.ParityFlags)
		if err != nil {
			evalErrs++
			continue
		}
		if cmp := diff.CompareResponses(expectedLegacy, gotModern, st.Rules); cmp.Matched {
			if err := s.store.SetClusterStatus(r.Context(), c.Signature, "fixed"); err != nil {
				evalErrs++
				continue
			}
			fixed++
		}
	}
	_ = s.store.AppendAudit(r.Context(), "clusters_reevaluated", actorFrom(r), fmt.Sprintf("%d open", checked), fmt.Sprintf("%d fixed", fixed),
		fmt.Sprintf("Replayed %d open clusters against current parity flags; %d resolved to fixed (errors=%d).", checked, fixed, evalErrs))
	writeJSON(w, http.StatusOK, map[string]int{"checked": checked, "fixed": fixed, "still_open": checked - fixed, "errors": evalErrs})
}

func (s *Server) handleAnalytics(w http.ResponseWriter, r *http.Request) {
	snap, err := s.store.GetAnalytics(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleWebhooks(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListWebhookDeliveries(r.Context(), 50)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "target_url": s.cfg.AlertWebhookURL})
}

func (s *Server) handleUpdateParity(w http.ResponseWriter, r *http.Request) {
	var flags engines.ParityFlags
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&flags); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid parity flags JSON"})
		return
	}
	var prevRaw []byte
	st, err := s.store.MutateState(r.Context(), func(cur *store.MigrationState) error {
		prevRaw, _ = json.Marshal(cur.ParityFlags)
		cur.ParityFlags = flags
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	nextRaw, _ := json.Marshal(flags)
	_ = s.store.AppendAudit(r.Context(), "parity_flags_updated", actorFrom(r), string(prevRaw), string(nextRaw), "Updated modern engine parity compatibility flags.")
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleUpdateRules(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Rules              diff.EquivalenceRules `json:"rules"`
		MaxMismatchRatePct *float64              `json:"max_mismatch_rate_pct"`
		MaxErrorRatePct    *float64              `json:"max_error_rate_pct"`
		MaxP95Ratio        *float64              `json:"max_p95_ratio"`
		BreakerWindow      *int                  `json:"breaker_window"`
		SampleRatePct      *int                  `json:"sample_rate_pct"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid rules JSON"})
		return
	}
	if body.Rules.NumericToleranceCents < 0 {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "numeric_tolerance_cents must be >= 0"})
		return
	}
	if body.MaxMismatchRatePct != nil && (*body.MaxMismatchRatePct < 0 || *body.MaxMismatchRatePct > 100) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "max_mismatch_rate_pct must be between 0 and 100"})
		return
	}
	if body.MaxErrorRatePct != nil && (*body.MaxErrorRatePct < 0 || *body.MaxErrorRatePct > 100) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "max_error_rate_pct must be between 0 and 100"})
		return
	}
	if body.MaxP95Ratio != nil && (*body.MaxP95Ratio < 1 || *body.MaxP95Ratio > 20) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "max_p95_ratio must be between 1 and 20"})
		return
	}
	if body.BreakerWindow != nil && (*body.BreakerWindow < 5 || *body.BreakerWindow > 500) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "breaker_window must be between 5 and 500"})
		return
	}
	if body.SampleRatePct != nil && (*body.SampleRatePct < 1 || *body.SampleRatePct > 100) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "sample_rate_pct must be between 1 and 100"})
		return
	}
	st, err := s.store.MutateState(r.Context(), func(cur *store.MigrationState) error {
		cur.Rules = body.Rules
		if body.MaxMismatchRatePct != nil {
			cur.MaxMismatchRatePct = *body.MaxMismatchRatePct
		}
		if body.MaxErrorRatePct != nil {
			cur.MaxErrorRatePct = *body.MaxErrorRatePct
		}
		if body.MaxP95Ratio != nil {
			cur.MaxP95Ratio = *body.MaxP95Ratio
		}
		if body.BreakerWindow != nil {
			cur.BreakerWindow = *body.BreakerWindow
		}
		if body.SampleRatePct != nil {
			cur.SampleRatePct = *body.SampleRatePct
		}
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "rules_updated", actorFrom(r), "", fmt.Sprintf("tol=%d¢ sla=%.1f%% err=%.1f%% p95=%.1fx", st.Rules.NumericToleranceCents, st.MaxMismatchRatePct, st.MaxErrorRatePct, st.MaxP95Ratio), "Updated equivalence rules & canary SLA.")
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleCutoverAdvance(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TargetStage string `json:"target_stage"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid body"})
		return
	}
	target := body.TargetStage
	if target != store.StageCanary5 && target != store.StageCanary25 && target != store.StageFull100 && target != store.StageReverseShadow {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "target_stage must be canary_5, canary_25, full_100, or reverse_shadow"})
		return
	}
	var prev string
	var gateBlockers []string
	errGateBlocked := errors.New("gate blocked")
	st, err := s.store.MutateState(r.Context(), func(cur *store.MigrationState) error {
		sum, err := s.store.GetShadowSummary(r.Context(), cur.BreakerWindow)
		if err != nil {
			return err
		}
		job, err := s.store.GetLatestBackfillJob(r.Context())
		if err != nil {
			return err
		}
		gateBlockers = evaluateGateBlockers(*cur, sum, job)[target]
		if len(gateBlockers) > 0 {
			return errGateBlocked
		}
		prev = cur.Stage
		cur.Stage = target
		cur.CanaryPct = store.StageCanaryPct(target)
		return nil
	})
	if errors.Is(err, errGateBlocked) {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "safety gate blocked promotion", "blockers": gateBlockers})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "cutover_advance", actorFrom(r), prev, target, fmt.Sprintf("Advanced live traffic to %s (%d%% modern).", target, st.CanaryPct))
	if s.notifier != nil {
		s.notifier.Emit(r.Context(), "cutover_advance", map[string]any{"from_stage": prev, "to_stage": target, "canary_pct": st.CanaryPct})
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleCutoverRollback(w http.ResponseWriter, r *http.Request) {
	var prev string
	st, err := s.store.MutateState(r.Context(), func(cur *store.MigrationState) error {
		prev = cur.Stage
		cur.Stage = store.StageShadow
		cur.CanaryPct = 0
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "manual_rollback", actorFrom(r), prev, store.StageShadow, "Emergency manual rollback snapped 100% of traffic back to legacy.")
	if s.notifier != nil {
		s.notifier.Emit(r.Context(), "manual_rollback", map[string]any{"from_stage": prev, "to_stage": store.StageShadow})
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleClearBreaker(w http.ResponseWriter, r *http.Request) {
	st, err := s.store.MutateState(r.Context(), func(cur *store.MigrationState) error {
		cur.BreakerTripped = false
		cur.BreakerReason = ""
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "breaker_cleared", actorFrom(r), "tripped", "armed", "Operator cleared tripped circuit breaker after remediation.")
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleGetBackfill(w http.ResponseWriter, r *http.Request) {
	total, _ := s.store.CountHistoricalRecords(r.Context())
	job, err := s.store.GetLatestBackfillJob(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	chunks := make([]store.BackfillChunk, 0)
	if job != nil {
		chunks, _ = s.store.ListBackfillChunks(r.Context(), job.ID)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total_historical_records": total,
		"job":                      job,
		"chunks":                   chunks,
	})
}

func (s *Server) handleRunBackfill(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ChunkSize int64 `json:"chunk_size"`
		MaxChunks int   `json:"max_chunks"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid backfill JSON"})
		return
	}
	job, err := s.backfill.Run(r.Context(), body.ChunkSize, body.MaxChunks, actorFrom(r))
	if err != nil {
		if errors.Is(err, backfill.ErrBackfillRunning) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	chunks, _ := s.store.ListBackfillChunks(r.Context(), job.ID)
	if job.Status == "failed_checksum" && s.notifier != nil {
		s.notifier.Emit(r.Context(), "backfill_failed_checksum", map[string]any{
			"job_id":           job.ID,
			"processed_rows":   job.ProcessedRows,
			"mismatched_rows":  job.MismatchedRows,
			"legacy_sum_cents": job.LegacySumCents,
			"modern_sum_cents": job.ModernSumCents,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": job, "chunks": chunks})
}

func (s *Server) handleResetBackfill(w http.ResponseWriter, r *http.Request) {
	if err := s.backfill.Reset(r.Context()); err != nil {
		if errors.Is(err, backfill.ErrBackfillRunning) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "backfill_reset", actorFrom(r), "", "idle", "Reset backfill job and chunk checksums.")
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

func (s *Server) handleAudit(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListAuditLogs(r.Context(), 120)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleAuditCSV(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListAuditLogs(r.Context(), 250)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", "attachment; filename=migration_audit.csv")
	cw := csv.NewWriter(w)
	_ = cw.Write([]string{"id", "created_at", "event_type", "actor", "from_state", "to_state", "note"})
	for _, a := range items {
		_ = cw.Write([]string{csvSafe(a.ID), csvSafe(a.CreatedAt), csvSafe(a.EventType), csvSafe(a.Actor), csvSafe(a.FromState), csvSafe(a.ToState), csvSafe(a.Note)})
	}
	cw.Flush()
}

func csvSafe(s string) string {
	if s != "" && strings.ContainsAny(s[:1], "=+-@\t\r") {
		return "'" + s
	}
	return s
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func findWebDist() string {
	candidates := []string{"web/dist", "./dist"}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			return c
		}
	}
	return ""
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (sw *statusWriter) WriteHeader(code int) {
	sw.status = code
	sw.ResponseWriter.WriteHeader(code)
}
