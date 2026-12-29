// Command loadtest spins up real separate HTTP listeners for legacy, modern, and the
// Shadow Migration Engine proxy, then measures concurrent throughput, p50/p95/p99 latency,
// stall isolation (150ms shadow delay), HTTP 500 fault isolation, and backpressure drops.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/backfill"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/proxy"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/server"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

type scenarioResult struct {
	name          string
	requests      int
	concurrency   int
	rps           float64
	p50MS         float64
	p95MS         float64
	p99MS         float64
	clientErrors  int64
	shadowDropped int64
	heapMB        float64
}

func main() {
	const (
		totalReqs   = 800
		concurrency = 16
	)

	// 1. Real Legacy HTTP microservice
	legacySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req engines.QuoteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(engines.EvaluateLegacy(req))
	}))
	defer legacySrv.Close()

	var modernDelay atomic.Int64
	var modernFail atomic.Bool

	// 2. Real Modern HTTP microservice with fault switches
	modernSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if d := modernDelay.Load(); d > 0 {
			time.Sleep(time.Duration(d) * time.Millisecond)
		}
		if modernFail.Load() {
			http.Error(w, "upstream overloaded", http.StatusInternalServerError)
			return
		}
		var req engines.QuoteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(engines.EvaluateModern(req, engines.AllParityEnabled()))
	}))
	defer modernSrv.Close()

	// Pre-encode deterministic request payloads once.
	batch := engines.GenerateTrafficBatch(totalReqs, 20261229)
	payloads := make([][]byte, len(batch))
	for i, q := range batch {
		b, _ := json.Marshal(q)
		payloads[i] = b
	}

	results := make([]scenarioResult, 0, 4)

	// Baseline: direct HTTP to Legacy service (no proxy hop).
	results = append(results, runLoad("Direct Legacy (no proxy)", legacySrv.URL+"/v1/billing/quote", payloads, concurrency, nil))

	// Proxy scenarios (fresh proxy+SQLite WAL per scenario for clean drop counters).
	cases := []struct {
		name  string
		delay int64
		fail  bool
		queue int
	}{
		{"Shadow Proxy (healthy dual-run)", 0, false, 1024},
		{"Shadow Proxy (150ms modern stall)", 150, false, 32},
		{"Shadow Proxy (modern HTTP 500)", 0, true, 1024},
	}

	tmpDir, err := os.MkdirTemp("", "sme-loadtest-*")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	for i, tc := range cases {
		modernDelay.Store(tc.delay)
		modernFail.Store(tc.fail)

		dbURL := "sqlite://" + filepath.Join(tmpDir, fmt.Sprintf("lt_%d.db", i))
		st, err := store.Open(context.Background(), dbURL)
		if err != nil {
			panic(err)
		}
		cfg := config.Config{
			LegacyUpstreamURL: legacySrv.URL,
			ModernUpstreamURL: modernSrv.URL,
			ShadowWorkers:     8,
			ShadowQueueSize:   tc.queue,
			ShadowTimeoutMS:   350,
			UpstreamTimeoutMS: 1000,
		}
		reg := metrics.NewRegistry()
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		router := proxy.NewRouter(cfg, st, reg, logger)
		bf := backfill.NewWorker(st, reg)
		srv := server.New(cfg, st, router, bf, reg, logger)
		proxySrv := httptest.NewServer(srv.Handler())

		res := runLoad(tc.name, proxySrv.URL+"/v1/billing/quote", payloads, concurrency, reg)
		results = append(results, res)

		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		router.Shutdown(shutCtx)
		cancel()
		proxySrv.Close()
		_ = st.Close()
	}

	fmt.Println("| Scenario | RPS | p50 (ms) | p95 (ms) | p99 (ms) | Client Errors | Shadow Drops | Heap (MB) |")
	fmt.Println("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
	for _, r := range results {
		fmt.Printf("| %s | %.0f | %.2f | %.2f | %.2f | %d | %d | %.1f |\n",
			r.name, r.rps, r.p50MS, r.p95MS, r.p99MS, r.clientErrors, r.shadowDropped, r.heapMB)
	}
}

func runLoad(name, url string, payloads [][]byte, concurrency int, reg *metrics.Registry) scenarioResult {
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     60 * time.Second,
		},
	}

	// Warmup connection pool.
	for i := 0; i < 16; i++ {
		resp, err := client.Post(url, "application/json", bytes.NewReader(payloads[i]))
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}

	lats := make([]float64, len(payloads))
	var errs atomic.Int64
	jobs := make(chan int, len(payloads))
	for i := range payloads {
		jobs <- i
	}
	close(jobs)

	t0 := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				s := time.Now()
				resp, err := client.Post(url, "application/json", bytes.NewReader(payloads[idx]))
				lats[idx] = float64(time.Since(s).Microseconds()) / 1000.0
				if err != nil {
					errs.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					errs.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(t0)

	sort.Float64s(lats)
	var dropped int64
	if reg != nil {
		dropped = reg.Snapshot()["shadow_dropped"].(int64)
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	return scenarioResult{
		name:          name,
		requests:      len(payloads),
		concurrency:   concurrency,
		rps:           float64(len(payloads)) / elapsed.Seconds(),
		p50MS:         pct(lats, 50),
		p95MS:         pct(lats, 95),
		p99MS:         pct(lats, 99),
		clientErrors:  errs.Load(),
		shadowDropped: dropped,
		heapMB:        float64(ms.HeapAlloc) / (1024 * 1024),
	}
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int((p / 100.0) * float64(len(sorted)-1))
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}
