package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/dualwrite"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/proxy"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

func (s *Server) registerV3Routes(mux *http.ServeMux) {
	// Ring-based cohort canary controls & decision preview
	mux.HandleFunc("PUT /api/cutover/rings", s.requireAdmin(s.handleUpdateRings))
	mux.HandleFunc("GET /api/cutover/route", s.handlePreviewRoute)

	// Stateful dual-write & drift reconciliation engine
	mux.HandleFunc("GET /api/dualwrite/reconcile", s.handleDualWriteReconcile)
	mux.HandleFunc("POST /api/dualwrite/write", s.requireAdmin(s.handleDualWriteOne))
	mux.HandleFunc("POST /api/dualwrite/simulate", s.requireAdmin(s.handleDualWriteSimulate))
	mux.HandleFunc("POST /api/dualwrite/repair", s.requireAdmin(s.handleDualWriteRepair))
	mux.HandleFunc("POST /api/dualwrite/reset", s.requireAdmin(s.handleDualWriteReset))

	// Diffy-style primary-vs-primary noise cancellation
	mux.HandleFunc("POST /api/calibration/run", s.requireAdmin(s.handleCalibrationRun))
	mux.HandleFunc("POST /api/calibration/apply", s.requireAdmin(s.handleCalibrationApply))

	// Generic HTTP shadow proxy (/proxy/*) & log viewer
	mux.HandleFunc("/proxy/", s.handleGenericShadowProxy)
	mux.HandleFunc("GET /api/proxy/logs", s.handleGenericProxyLogs)
}

func (s *Server) handleUpdateRings(w http.ResponseWriter, r *http.Request) {
	var body struct {
		CanaryAllowlist []string `json:"canary_allowlist"`
		CanaryDenylist  []string `json:"canary_denylist"`
		CanaryRegions   []string `json:"canary_regions"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid rings JSON"})
		return
	}
	allow := store.NormalizeList(body.CanaryAllowlist)
	deny := store.NormalizeList(body.CanaryDenylist)
	regions := store.NormalizeList(body.CanaryRegions)

	st, err := s.store.MutateState(r.Context(), func(cur *store.MigrationState) error {
		cur.CanaryAllowlist = allow
		cur.CanaryDenylist = deny
		cur.CanaryRegions = regions
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	note := fmt.Sprintf("allow=%d deny=%d regions=%v", len(allow), len(deny), regions)
	_ = s.store.AppendAudit(r.Context(), "canary_rings_updated", actorFrom(r), "", note, "Updated cohort canary allowlist, denylist, and region rings.")
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handlePreviewRoute(w http.ResponseWriter, r *http.Request) {
	cid := strings.TrimSpace(r.URL.Query().Get("customer_id"))
	reg := strings.TrimSpace(r.URL.Query().Get("region"))
	st, err := s.store.GetState(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	serveModern, reason := proxy.RouteDecision(st, cid, reg)
	eng := "legacy"
	if serveModern {
		eng = "modern"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"customer_id": cid,
		"region":      reg,
		"stage":       st.Stage,
		"engine":      eng,
		"reason":      reason,
		"bucket":      proxy.BucketForCustomer(cid),
	})
}

func (s *Server) handleDualWriteReconcile(w http.ResponseWriter, r *http.Request) {
	rep, err := s.store.ReconcileLedgers(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleDualWriteOne(w http.ResponseWriter, r *http.Request) {
	var req dualwrite.WriteRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid dual-write JSON"})
		return
	}
	out, err := s.reconciler.ExecuteDualWrite(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleDualWriteSimulate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Count        int   `json:"count"`
		InjectFaults *bool `json:"inject_faults"`
		Seed         int64 `json:"seed"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid simulate JSON"})
		return
	}
	inject := true
	if body.InjectFaults != nil {
		inject = *body.InjectFaults
	}
	if body.Count <= 0 {
		body.Count = 25
	}
	written, drifted, err := s.reconciler.SimulateBatch(r.Context(), body.Count, inject, body.Seed)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "dual_write_simulated", actorFrom(r), "", fmt.Sprintf("%d rows", written),
		fmt.Sprintf("Simulated %d dual-write ledger mutations (faults=%v, drifted=%d).", written, inject, drifted))
	rep, err := s.store.ReconcileLedgers(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"written": written, "drifted": drifted, "report": rep})
}

func (s *Server) handleDualWriteRepair(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Direction string   `json:"direction"`
		Keys      []string `json:"keys"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid repair JSON"})
		return
	}
	res, err := s.reconciler.Repair(r.Context(), body.Direction, body.Keys)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "dual_write_repaired", actorFrom(r), res.Direction,
		fmt.Sprintf("repaired=%d deleted=%d", res.Repaired, res.Deleted),
		fmt.Sprintf("Reconciled ledger drift (%s): repaired=%d, deleted=%d.", res.Direction, res.Repaired, res.Deleted))
	if s.notifier != nil && (res.Repaired > 0 || res.Deleted > 0) {
		s.notifier.Emit(r.Context(), "dual_write_repaired", map[string]any{
			"direction": res.Direction,
			"repaired":  res.Repaired,
			"deleted":   res.Deleted,
		})
	}
	rep, _ := s.store.ReconcileLedgers(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{"result": res, "report": rep})
}

func (s *Server) handleDualWriteReset(w http.ResponseWriter, r *http.Request) {
	if err := s.store.ResetDualWrite(r.Context()); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "dual_write_reset", actorFrom(r), "", "empty", "Cleared dual-write ledgers and events.")
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

func (s *Server) handleCalibrationRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Count int `json:"count"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid calibration JSON"})
		return
	}
	if body.Count <= 0 {
		body.Count = 16
	}
	if body.Count > 100 {
		body.Count = 100
	}

	reqs := engines.GenerateTrafficBatch(body.Count, time.Now().UnixNano()%100000+777)
	pairs := make([][2][]byte, 0, len(reqs))
	for i, req := range reqs {
		a, err := s.router.EvaluateLegacy(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "calibration legacy call A failed: " + err.Error()})
			return
		}
		reqB := req
		reqB.RequestID = fmt.Sprintf("%s-repeat-%d", req.RequestID, i)
		b, err := s.router.EvaluateLegacy(r.Context(), reqB)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "calibration legacy call B failed: " + err.Error()})
			return
		}
		// Only synthesize volatile jitter in built-in demo mode; external upstreams report real volatility.
		if s.cfg.LegacyUpstreamURL == "" {
			b.ComputedAt = time.Now().UTC().Add(time.Duration(i+1) * time.Millisecond).Format(time.RFC3339Nano)
			if len(b.TaxLines) > 1 {
				rev := make([]engines.TaxLineOutput, len(b.TaxLines))
				for j := range b.TaxLines {
					rev[j] = b.TaxLines[len(b.TaxLines)-1-j]
				}
				b.TaxLines = rev
			}
		}
		ra, _ := json.Marshal(a)
		rb, _ := json.Marshal(b)
		pairs = append(pairs, [2][]byte{ra, rb})
	}
	report, err := diff.DiscoverVolatilePaths(pairs)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "diffy_calibration_run", actorFrom(r),
		fmt.Sprintf("%d A/A pairs", report.PairsChecked),
		fmt.Sprintf("%d volatile", report.VolatileFieldCount),
		fmt.Sprintf("Discovered ignore=%v unordered=%v.", report.SuggestedIgnorePaths, report.SuggestedUnorderedPaths))
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleCalibrationApply(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IgnorePaths    []string `json:"ignore_paths"`
		UnorderedPaths []string `json:"unordered_paths"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid calibration apply JSON"})
		return
	}
	st, err := s.store.MutateState(r.Context(), func(cur *store.MigrationState) error {
		cur.Rules.IgnorePaths = store.NormalizeList(append(cur.Rules.IgnorePaths, body.IgnorePaths...))
		cur.Rules.UnorderedArrayPaths = store.NormalizeList(append(cur.Rules.UnorderedArrayPaths, body.UnorderedPaths...))
		return nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.AppendAudit(r.Context(), "diffy_calibration_applied", actorFrom(r), "", "rules updated",
		fmt.Sprintf("Applied volatile ignore_paths=%v unordered=%v.", st.Rules.IgnorePaths, st.Rules.UnorderedArrayPaths))
	writeJSON(w, http.StatusOK, st)
}

var hopByHopHeaders = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailers":            true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
	"Host":                true,
}

func (s *Server) handleGenericShadowProxy(w http.ResponseWriter, r *http.Request) {
	subPath := strings.TrimPrefix(r.URL.Path, "/proxy")
	if subPath == "" {
		subPath = "/"
	}
	bodyBytes, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
		return
	}

	st, err := s.store.GetState(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	rules := st.Rules
	if hdr := strings.TrimSpace(r.Header.Get("X-Shadow-Ignore-Paths")); hdr != "" {
		extra := strings.Split(hdr, ",")
		rules.IgnorePaths = store.NormalizeList(append(append([]string{}, rules.IgnorePaths...), extra...))
	}

	var legStatus, modStatus int
	var legBody, modBody []byte
	var legMS, modMS float64
	mode := "builtin-demo"

	if s.cfg.GenericLegacyURL != "" && s.cfg.GenericModernURL != "" {
		mode = "external-http"
		t0 := time.Now()
		legStatus, legBody, err = forwardGeneric(r.Context(), s.proxyClient, s.cfg.GenericLegacyURL+subPath, r, bodyBytes)
		legMS = float64(time.Since(t0).Microseconds()) / 1000.0
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "legacy proxy upstream failed: " + err.Error()})
			return
		}
		t1 := time.Now()
		modStatus, modBody, err = forwardGeneric(r.Context(), s.proxyClient, s.cfg.GenericModernURL+subPath, r, bodyBytes)
		modMS = float64(time.Since(t1).Microseconds()) / 1000.0
		if err != nil {
			modStatus = http.StatusBadGateway
			modBody = []byte(fmt.Sprintf(`{"error":%q}`, err.Error()))
		}
	} else {
		t0 := time.Now()
		legStatus, legBody = demoGenericResponse("legacy", r.Method, subPath, bodyBytes)
		legMS = float64(time.Since(t0).Microseconds()) / 1000.0
		t1 := time.Now()
		modStatus, modBody = demoGenericResponse("modern", r.Method, subPath, bodyBytes)
		modMS = float64(time.Since(t1).Microseconds()) / 1000.0
	}

	cmp, cmpErr := diff.CompareGenericJSON(legBody, modBody, rules)
	matched := cmpErr == nil && legStatus == modStatus && cmp.Matched
	diffCount := len(cmp.FieldDiffs)
	diffsRaw, _ := json.Marshal(cmp.FieldDiffs)
	if diffsRaw == nil {
		diffsRaw = []byte("[]")
	}

	_ = s.store.RecordGenericShadowLog(r.Context(), store.GenericShadowLog{
		Method:          r.Method,
		Path:            subPath,
		StatusLegacy:    legStatus,
		StatusModern:    modStatus,
		Matched:         matched,
		DiffCount:       diffCount,
		DiffsJSON:       string(diffsRaw),
		LatencyLegacyMS: legMS,
		LatencyModernMS: modMS,
	})

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Shadow-Proxy-Mode", mode)
	w.Header().Set("X-Shadow-Matched", strconv.FormatBool(matched))
	w.Header().Set("X-Shadow-Diff-Count", strconv.Itoa(diffCount))
	w.WriteHeader(legStatus)
	_, _ = w.Write(legBody)
}

func forwardGeneric(ctx context.Context, client *http.Client, targetURL string, orig *http.Request, body []byte) (int, []byte, error) {
	if orig.URL.RawQuery != "" {
		targetURL += "?" + orig.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(ctx, orig.Method, targetURL, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	for k, vals := range orig.Header {
		if hopByHopHeaders[http.CanonicalHeaderKey(k)] {
			continue
		}
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	return resp.StatusCode, out, err
}

func demoGenericResponse(engine, method, path string, body []byte) (int, []byte) {
	now := store.FormatTS(time.Now())
	var reqMap map[string]any
	_ = json.Unmarshal(body, &reqMap)
	orderID := "ord-demo-100"
	if v, ok := reqMap["order_id"].(string); ok && v != "" {
		orderID = v
	}
	if engine == "legacy" {
		out, _ := json.Marshal(map[string]any{
			"engine_version": "legacy-rest-v1",
			"method":         method,
			"path":           path,
			"order_id":       orderID,
			"subtotal_cents": 12500,
			"discount_note":  "",
			"shipping_cents": 0,
			"computed_at":    now,
		})
		return http.StatusOK, out
	}
	out, _ := json.Marshal(map[string]any{
		"engine_version": "modern-rest-v2",
		"method":         method,
		"path":           path,
		"order_id":       orderID,
		"subtotal_cents": 12500,
		"discount_note":  nil,
		"shipping_cents": 500,
		"computed_at":    now,
	})
	return http.StatusOK, out
}

func (s *Server) handleGenericProxyLogs(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListGenericShadowLogs(r.Context(), 40)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	mode := "builtin-demo"
	if s.cfg.GenericLegacyURL != "" && s.cfg.GenericModernURL != "" {
		mode = "external-http"
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "proxy_mode": mode})
}
