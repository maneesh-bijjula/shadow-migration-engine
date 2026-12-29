package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/notify"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

type shadowTask struct {
	req          engines.QuoteRequest
	primaryEng   string
	primaryResp  engines.QuoteResponse
	primaryLatMS float64
	state        store.MigrationState
}

type Router struct {
	cfg        config.Config
	store      *store.Store
	metrics    *metrics.Registry
	httpClient *http.Client
	shadowCh   chan shadowTask
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
	closed     atomic.Bool
	breakerMu  sync.Mutex
	logger     *slog.Logger
	notifier   *notify.Dispatcher
	sampleSeq  atomic.Uint64
}

func NewRouter(cfg config.Config, st *store.Store, reg *metrics.Registry, logger *slog.Logger) *Router {
	ctx, cancel := context.WithCancel(context.Background())
	r := &Router{
		cfg:     cfg,
		store:   st,
		metrics: reg,
		httpClient: &http.Client{
			Timeout: time.Duration(cfg.UpstreamTimeoutMS) * time.Millisecond,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		shadowCh: make(chan shadowTask, cfg.ShadowQueueSize),
		ctx:      ctx,
		cancel:   cancel,
		logger:   logger,
	}
	for i := 0; i < cfg.ShadowWorkers; i++ {
		r.wg.Add(1)
		go r.workerLoop()
	}
	return r
}

// SetHTTPClient overrides the upstream HTTP client (useful for custom transports or tests).
func (r *Router) SetHTTPClient(client *http.Client) {
	if client != nil {
		r.httpClient = client
	}
}

// SetNotifier attaches an outbound HMAC-SHA256 webhook dispatcher for breaker alerts.
func (r *Router) SetNotifier(n *notify.Dispatcher) {
	r.notifier = n
}

// Shutdown drains queued shadow comparisons up to ctx deadline without blocking forever.
func (r *Router) Shutdown(ctx context.Context) {
	if !r.closed.CompareAndSwap(false, true) {
		return
	}
	close(r.shadowCh)
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		r.cancel()
	}
}

func (r *Router) workerLoop() {
	defer r.wg.Done()
	for task := range r.shadowCh {
		r.metrics.SetQueueDepth(int64(len(r.shadowCh)))
		tCtx, cancel := context.WithTimeout(r.ctx, time.Duration(r.cfg.ShadowTimeoutMS)*time.Millisecond)
		r.compareAndRecord(tCtx, task)
		cancel()
		r.metrics.RecordShadowCompleted()
	}
	r.metrics.SetQueueDepth(0)
}

// BucketForCustomer maps customer_id deterministically into [0, 99] via FNV-1a consistent hashing
// so sticky customers stay pinned to the same engine throughout a canary ramp.
func BucketForCustomer(customerID string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(customerID))
	return int(h.Sum32() % 100)
}

// RouteDecision applies deterministic ring-based canary precedence:
// breaker -> shadow stage -> denylist holdback -> allowlist ring -> full/reverse_shadow -> region ring -> FNV-1a bucket.
func RouteDecision(st store.MigrationState, customerID, region string) (bool, string) {
	if st.BreakerTripped {
		return false, "breaker_tripped"
	}
	if st.Stage == store.StageShadow {
		return false, "stage_shadow"
	}
	for _, id := range st.CanaryDenylist {
		if id == customerID {
			return false, "denylist_holdback"
		}
	}
	for _, id := range st.CanaryAllowlist {
		if id == customerID {
			return true, "allowlist_ring"
		}
	}
	if st.Stage == store.StageFull100 || st.Stage == store.StageReverseShadow {
		return true, st.Stage
	}
	if len(st.CanaryRegions) > 0 {
		allowed := false
		for _, reg := range st.CanaryRegions {
			if reg == region {
				allowed = true
				break
			}
		}
		if !allowed {
			return false, "region_ring_excluded"
		}
	}
	if BucketForCustomer(customerID) < st.CanaryPct {
		return true, "fnv1a_bucket"
	}
	return false, "fnv1a_bucket"
}

// HandleQuote serves the primary response immediately while teeing the shadow engine
// asynchronously via a bounded worker pool (dropping safely under backpressure).
func (r *Router) HandleQuote(ctx context.Context, req engines.QuoteRequest) (engines.QuoteResponse, string, error) {
	t0 := time.Now()
	if req.RequestID == "" {
		req.RequestID = store.NewID("req")
	}
	if req.Timestamp.IsZero() {
		req.Timestamp = time.Now().UTC()
	}
	if req.Currency == "" {
		req.Currency = "USD"
	}
	if req.FXRateMicros <= 0 {
		req.FXRateMicros = 1_000_000
	}

	st, err := r.store.GetState(ctx)
	if err != nil {
		return engines.QuoteResponse{}, "", err
	}

	serveModern, _ := RouteDecision(st, req.CustomerID, req.Region)

	primaryEng := "legacy"
	var primaryResp engines.QuoteResponse
	if serveModern {
		primaryEng = "modern"
		primaryResp, err = r.callModern(ctx, req, st.ParityFlags)
		if err != nil {
			modernLatMS := float64(time.Since(t0).Microseconds()) / 1000.0
			r.recordModernPrimaryError(ctx, req, st, modernLatMS)
			return engines.QuoteResponse{}, primaryEng, err
		}
	} else {
		primaryResp, err = r.callLegacy(ctx, req)
	}
	if err != nil {
		return engines.QuoteResponse{}, primaryEng, err
	}
	elapsed := time.Since(t0)
	r.metrics.ObserveProxy(primaryEng, elapsed.Seconds())

	// Respect configured shadow sampling rate.
	if st.SampleRatePct > 0 && !r.closed.Load() {
		seq := r.sampleSeq.Add(1)
		if st.SampleRatePct >= 100 || int(seq%100) < st.SampleRatePct {
			task := shadowTask{
				req:          req,
				primaryEng:   primaryEng,
				primaryResp:  primaryResp,
				primaryLatMS: float64(elapsed.Microseconds()) / 1000.0,
				state:        st,
			}
			select {
			case r.shadowCh <- task:
				r.metrics.RecordShadowEnqueued()
				r.metrics.SetQueueDepth(int64(len(r.shadowCh)))
			default:
				// Never block primary traffic on slow shadow pipeline.
				r.metrics.RecordShadowDropped()
			}
		}
	}

	return primaryResp, primaryEng, nil
}

// ExecuteBatchSync runs deterministic shadow comparisons synchronously for operator simulations
// and tests so the caller sees finalized cluster & breaker outcomes immediately.
func (r *Router) ExecuteBatchSync(ctx context.Context, reqs []engines.QuoteRequest) (map[string]any, error) {
	matched := 0
	mismatched := 0
	servedLegacy := 0
	servedModern := 0
	trippedNow := false

	for _, req := range reqs {
		t0 := time.Now()
		st, err := r.store.GetState(ctx)
		if err != nil {
			return nil, err
		}
		serveModern, _ := RouteDecision(st, req.CustomerID, req.Region)
		primaryEng := "legacy"
		var primaryResp engines.QuoteResponse
		if serveModern {
			primaryEng = "modern"
			servedModern++
			primaryResp, err = r.callModern(ctx, req, st.ParityFlags)
			if err != nil {
				modernLatMS := float64(time.Since(t0).Microseconds()) / 1000.0
				elapsed := time.Since(t0)
				r.metrics.ObserveProxy(primaryEng, elapsed.Seconds())
				tripped := r.recordModernPrimaryError(ctx, req, st, modernLatMS)
				mismatched++
				if tripped {
					trippedNow = true
				}
				continue
			}
		} else {
			servedLegacy++
			primaryResp, err = r.callLegacy(ctx, req)
		}
		if err != nil {
			return nil, err
		}
		elapsed := time.Since(t0)
		r.metrics.ObserveProxy(primaryEng, elapsed.Seconds())

		ok, tripped := r.compareAndRecord(ctx, shadowTask{
			req:          req,
			primaryEng:   primaryEng,
			primaryResp:  primaryResp,
			primaryLatMS: float64(elapsed.Microseconds()) / 1000.0,
			state:        st,
		})
		if ok {
			matched++
		} else {
			mismatched++
		}
		if tripped {
			trippedNow = true
		}
	}

	return map[string]any{
		"executed":      len(reqs),
		"matched":       matched,
		"mismatched":    mismatched,
		"served_legacy": servedLegacy,
		"served_modern": servedModern,
		"breaker_fired": trippedNow,
	}, nil
}

func (r *Router) compareAndRecord(ctx context.Context, task shadowTask) (bool, bool) {
	var legacyResp, modernResp engines.QuoteResponse
	var err error
	legacyLatMS := task.primaryLatMS
	modernLatMS := task.primaryLatMS
	modernErr := false

	tAlt := time.Now()
	if task.primaryEng == "legacy" {
		legacyResp = task.primaryResp
		modernResp, err = r.callModern(ctx, task.req, task.state.ParityFlags)
		modernLatMS = float64(time.Since(tAlt).Microseconds()) / 1000.0
		if err != nil {
			modernErr = true
		}
	} else {
		modernResp = task.primaryResp
		legacyResp, err = r.callLegacy(ctx, task.req)
		legacyLatMS = float64(time.Since(tAlt).Microseconds()) / 1000.0
	}
	if err != nil && !modernErr {
		if r.logger != nil {
			r.logger.Warn("shadow_call_failed", "request_id", task.req.RequestID, "error", err.Error())
		}
		return false, false
	}

	var cmp diff.ComparisonResult
	if modernErr {
		cmp = diff.ComparisonResult{
			Matched:          false,
			ClusterSignature: "sig-modern-err",
			ClusterLabel:     "Modern Engine Timeout / Error",
			Category:         "modern_upstream_error",
			DollarDriftCents: legacyResp.SettledUSDCents,
		}
	} else {
		cmp = diff.CompareResponses(legacyResp, modernResp, task.state.Rules)
	}
	r.metrics.RecordDiff(cmp.Matched, cmp.Category)

	redacted := diff.RedactRequest(task.req)
	rec := store.ShadowRecord{
		RequestID:        task.req.RequestID,
		CustomerID:       task.req.CustomerID,
		Region:           task.req.Region,
		Currency:         task.req.Currency,
		ServedEngine:     task.primaryEng,
		Matched:          cmp.Matched,
		ClusterSignature: cmp.ClusterSignature,
		Category:         cmp.Category,
		DollarDriftCents: cmp.DollarDriftCents,
		LegacyTotalCents: legacyResp.TotalCents,
		ModernTotalCents: modernResp.TotalCents,
		LegacyUSDCents:   legacyResp.SettledUSDCents,
		ModernUSDCents:   modernResp.SettledUSDCents,
		LatencyMS:        legacyLatMS,
		ModernLatencyMS:  modernLatMS,
		ModernError:      modernErr,
	}
	if err := r.store.RecordShadowOutcome(ctx, rec, cmp, redacted, legacyResp, modernResp); err != nil {
		if r.logger != nil {
			r.logger.Warn("shadow_record_failed", "request_id", task.req.RequestID, "error", err.Error())
		}
		return cmp.Matched, false
	}

	tripped := false
	if task.state.Stage != store.StageShadow && (!cmp.Matched || modernErr || modernLatMS > 50.0) {
		tripped = r.evaluateCircuitBreaker(ctx)
	}
	return cmp.Matched, tripped
}

func (r *Router) recordModernPrimaryError(ctx context.Context, req engines.QuoteRequest, st store.MigrationState, modernLatMS float64) bool {
	tLeg := time.Now()
	legacyResp, err := r.callLegacy(ctx, req)
	legacyLatMS := float64(time.Since(tLeg).Microseconds()) / 1000.0
	if err != nil {
		legacyResp = engines.QuoteResponse{RequestID: req.RequestID, Currency: req.Currency}
	}
	cmp := diff.ComparisonResult{
		Matched:          false,
		ClusterSignature: "sig-modern-err",
		ClusterLabel:     "Modern Engine Timeout / Error",
		Category:         "modern_upstream_error",
		DollarDriftCents: legacyResp.SettledUSDCents,
	}
	r.metrics.RecordDiff(false, cmp.Category)
	redacted := diff.RedactRequest(req)
	rec := store.ShadowRecord{
		RequestID:        req.RequestID,
		CustomerID:       req.CustomerID,
		Region:           req.Region,
		Currency:         req.Currency,
		ServedEngine:     "modern",
		Matched:          false,
		ClusterSignature: cmp.ClusterSignature,
		Category:         cmp.Category,
		DollarDriftCents: cmp.DollarDriftCents,
		LegacyTotalCents: legacyResp.TotalCents,
		LegacyUSDCents:   legacyResp.SettledUSDCents,
		LatencyMS:        legacyLatMS,
		ModernLatencyMS:  modernLatMS,
		ModernError:      true,
	}
	if err := r.store.RecordShadowOutcome(ctx, rec, cmp, redacted, legacyResp, engines.QuoteResponse{}); err != nil {
		if r.logger != nil {
			r.logger.Warn("shadow_record_failed", "request_id", req.RequestID, "error", err.Error())
		}
		return false
	}
	if st.Stage != store.StageShadow {
		return r.evaluateCircuitBreaker(ctx)
	}
	return false
}

func (r *Router) evaluateCircuitBreaker(ctx context.Context) bool {
	r.breakerMu.Lock()
	defer r.breakerMu.Unlock()

	var trippedNow bool
	var prevStage string
	var rate float64
	var errRate float64
	var recentTotal int64
	var reason string

	_, err := r.store.MutateState(ctx, func(st *store.MigrationState) error {
		if st.Stage == store.StageShadow || st.BreakerTripped {
			return nil
		}
		win := st.BreakerWindow
		if win < 5 {
			win = 5
		}
		recent, err := r.store.ListRecentShadow(ctx, win)
		if err != nil || len(recent) < win {
			return nil
		}
		var mismatched, modernErrs int64
		legLats := make([]float64, 0, len(recent))
		modLats := make([]float64, 0, len(recent))
		for _, rec := range recent {
			if !rec.Matched {
				mismatched++
			}
			if rec.ModernError {
				modernErrs++
			}
			legLats = append(legLats, rec.LatencyMS)
			modLats = append(modLats, rec.ModernLatencyMS)
		}
		recentTotal = int64(len(recent))
		rate = (float64(mismatched) / float64(recentTotal)) * 100.0
		errRate = (float64(modernErrs) / float64(recentTotal)) * 100.0

		if errRate > st.MaxErrorRatePct {
			reason = fmt.Sprintf("Auto-rollback tripped: modern error rate %.1f%% (%d/%d) exceeded %.1f%% SLA.", errRate, modernErrs, recentTotal, st.MaxErrorRatePct)
		} else if rate > st.MaxMismatchRatePct {
			reason = fmt.Sprintf("Auto-rollback tripped: %.1f%% mismatch rate over last %d requests exceeded %.1f%% SLA.", rate, recentTotal, st.MaxMismatchRatePct)
		} else if st.MaxP95Ratio > 0 {
			legP95 := store.Percentile(legLats, 95)
			modP95 := store.Percentile(modLats, 95)
			baseP95 := legP95
			if baseP95 < 1.0 {
				baseP95 = 1.0
			}
			ratio := modP95 / baseP95
			// Apply a 50ms floor so normal sub-millisecond GC jitter never causes false rollbacks.
			if modP95 > 50.0 && ratio > st.MaxP95Ratio {
				reason = fmt.Sprintf("Auto-rollback tripped: latency SLA breach (modern p95=%.1fms, %.1fx baseline > %.1fx limit).", modP95, ratio, st.MaxP95Ratio)
			}
		}
		if reason == "" {
			return nil
		}

		prevStage = st.Stage
		st.Stage = store.StageShadow
		st.CanaryPct = 0
		st.BreakerTripped = true
		st.BreakerReason = reason
		trippedNow = true
		return nil
	})
	if err != nil || !trippedNow {
		return false
	}
	_ = r.store.AppendAudit(ctx, "circuit_breaker_trip", "circuit-breaker", prevStage, store.StageShadow, reason)
	r.metrics.RecordBreakerTrip()
	if r.notifier != nil {
		r.notifier.Emit(ctx, "circuit_breaker_trip", map[string]any{
			"from_stage":   prevStage,
			"to_stage":     store.StageShadow,
			"mismatch_pct": rate,
			"error_pct":    errRate,
			"window":       recentTotal,
			"reason":       reason,
		})
	}
	if r.logger != nil {
		r.logger.Error("circuit_breaker_tripped", "from_stage", prevStage, "mismatch_pct", rate, "error_pct", errRate, "window", recentTotal, "reason", reason)
	}
	return true
}

// EvaluateModern evaluates the modern candidate via the configured external HTTP upstream
// when MODERN_UPSTREAM_URL is set, otherwise using the built-in billing engine.
func (r *Router) EvaluateModern(ctx context.Context, req engines.QuoteRequest, flags engines.ParityFlags) (engines.QuoteResponse, error) {
	return r.callModern(ctx, req, flags)
}

// EvaluateLegacy evaluates the legacy primary via LEGACY_UPSTREAM_URL when configured,
// otherwise using the built-in reference legacy billing engine.
func (r *Router) EvaluateLegacy(ctx context.Context, req engines.QuoteRequest) (engines.QuoteResponse, error) {
	return r.callLegacy(ctx, req)
}

func (r *Router) callLegacy(ctx context.Context, req engines.QuoteRequest) (engines.QuoteResponse, error) {
	if r.cfg.LegacyUpstreamURL != "" {
		return r.postUpstream(ctx, r.cfg.LegacyUpstreamURL+"/v1/billing/quote", req)
	}
	return engines.EvaluateLegacy(req), nil
}

func (r *Router) callModern(ctx context.Context, req engines.QuoteRequest, flags engines.ParityFlags) (engines.QuoteResponse, error) {
	if r.cfg.ModernUpstreamURL != "" {
		return r.postUpstream(ctx, r.cfg.ModernUpstreamURL+"/v1/billing/quote", req)
	}
	return engines.EvaluateModern(req, flags), nil
}

func (r *Router) postUpstream(ctx context.Context, url string, req engines.QuoteRequest) (engines.QuoteResponse, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return engines.QuoteResponse{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return engines.QuoteResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Request-Id", req.RequestID)
	resp, err := r.httpClient.Do(httpReq)
	if err != nil {
		return engines.QuoteResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return engines.QuoteResponse{}, fmt.Errorf("upstream %s returned HTTP %d", url, resp.StatusCode)
	}
	var out engines.QuoteResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return engines.QuoteResponse{}, err
	}
	return out, nil
}
