package metrics

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

var latBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0}

type Registry struct {
	mu               sync.Mutex
	proxyServed      map[string]int64
	mismatchByCat    map[string]int64
	durBuckets       []int64
	durCount         int64
	durSum           float64
	shadowEnqueued   atomic.Int64
	shadowCompleted  atomic.Int64
	shadowDropped    atomic.Int64
	shadowMatched    atomic.Int64
	shadowMismatched atomic.Int64
	breakerTrips     atomic.Int64
	backfillRows     atomic.Int64
	shadowQueueDepth atomic.Int64
}

func NewRegistry() *Registry {
	return &Registry{
		proxyServed:   make(map[string]int64),
		mismatchByCat: make(map[string]int64),
		durBuckets:    make([]int64, len(latBuckets)),
	}
}

func (r *Registry) ObserveProxy(engine string, durationS float64) {
	r.mu.Lock()
	r.proxyServed[engine]++
	for i, b := range latBuckets {
		if durationS <= b {
			r.durBuckets[i]++
		}
	}
	r.durCount++
	r.durSum += durationS
	r.mu.Unlock()
}

func (r *Registry) RecordShadowEnqueued()  { r.shadowEnqueued.Add(1) }
func (r *Registry) RecordShadowDropped()   { r.shadowDropped.Add(1) }
func (r *Registry) RecordShadowCompleted() { r.shadowCompleted.Add(1) }
func (r *Registry) RecordBreakerTrip()     { r.breakerTrips.Add(1) }
func (r *Registry) AddBackfillRows(n int64) { r.backfillRows.Add(n) }
func (r *Registry) SetQueueDepth(n int64)  { r.shadowQueueDepth.Store(n) }

func (r *Registry) RecordDiff(matched bool, category string) {
	if matched {
		r.shadowMatched.Add(1)
		return
	}
	r.shadowMismatched.Add(1)
	r.mu.Lock()
	r.mismatchByCat[category]++
	r.mu.Unlock()
}

func (r *Registry) Snapshot() map[string]any {
	r.mu.Lock()
	served := make(map[string]int64, len(r.proxyServed))
	for k, v := range r.proxyServed {
		served[k] = v
	}
	cats := make(map[string]int64, len(r.mismatchByCat))
	for k, v := range r.mismatchByCat {
		cats[k] = v
	}
	cnt := r.durCount
	sum := r.durSum
	r.mu.Unlock()

	avgMS := 0.0
	if cnt > 0 {
		avgMS = (sum / float64(cnt)) * 1000.0
	}

	return map[string]any{
		"proxy_served":       served,
		"avg_proxy_ms":       avgMS,
		"shadow_enqueued":    r.shadowEnqueued.Load(),
		"shadow_completed":   r.shadowCompleted.Load(),
		"shadow_dropped":     r.shadowDropped.Load(),
		"shadow_matched":     r.shadowMatched.Load(),
		"shadow_mismatched":  r.shadowMismatched.Load(),
		"shadow_queue_depth": r.shadowQueueDepth.Load(),
		"mismatch_by_cat":    cats,
		"breaker_trips":      r.breakerTrips.Load(),
		"backfill_rows":      r.backfillRows.Load(),
	}
}

func (r *Registry) RenderPrometheus() string {
	var b strings.Builder
	r.mu.Lock()
	servedKeys := make([]string, 0, len(r.proxyServed))
	for k := range r.proxyServed {
		servedKeys = append(servedKeys, k)
	}
	sort.Strings(servedKeys)
	b.WriteString("# HELP migration_proxy_requests_total Total primary billing requests served by engine.\n")
	b.WriteString("# TYPE migration_proxy_requests_total counter\n")
	for _, k := range servedKeys {
		fmt.Fprintf(&b, "migration_proxy_requests_total{engine=\"%s\"} %d\n", k, r.proxyServed[k])
	}

	b.WriteString("# HELP migration_proxy_duration_seconds Primary request latency histogram.\n")
	b.WriteString("# TYPE migration_proxy_duration_seconds histogram\n")
	for i, le := range latBuckets {
		fmt.Fprintf(&b, "migration_proxy_duration_seconds_bucket{le=\"%g\"} %d\n", le, r.durBuckets[i])
	}
	fmt.Fprintf(&b, "migration_proxy_duration_seconds_bucket{le=\"+Inf\"} %d\n", r.durCount)
	fmt.Fprintf(&b, "migration_proxy_duration_seconds_sum %.6f\n", r.durSum)
	fmt.Fprintf(&b, "migration_proxy_duration_seconds_count %d\n", r.durCount)

	catKeys := make([]string, 0, len(r.mismatchByCat))
	for k := range r.mismatchByCat {
		catKeys = append(catKeys, k)
	}
	sort.Strings(catKeys)
	b.WriteString("# HELP migration_shadow_mismatches_by_category Shadow mismatches grouped by root-cause cluster.\n")
	b.WriteString("# TYPE migration_shadow_mismatches_by_category counter\n")
	for _, k := range catKeys {
		fmt.Fprintf(&b, "migration_shadow_mismatches_by_category{category=\"%s\"} %d\n", k, r.mismatchByCat[k])
	}
	r.mu.Unlock()

	fmt.Fprintf(&b, "# HELP migration_shadow_enqueued_total Async shadow comparisons enqueued.\n# TYPE migration_shadow_enqueued_total counter\nmigration_shadow_enqueued_total %d\n", r.shadowEnqueued.Load())
	fmt.Fprintf(&b, "# HELP migration_shadow_dropped_total Async shadow tasks dropped due to full queue.\n# TYPE migration_shadow_dropped_total counter\nmigration_shadow_dropped_total %d\n", r.shadowDropped.Load())
	fmt.Fprintf(&b, "# HELP migration_shadow_matched_total Clean shadow comparisons.\n# TYPE migration_shadow_matched_total counter\nmigration_shadow_matched_total %d\n", r.shadowMatched.Load())
	fmt.Fprintf(&b, "# HELP migration_shadow_mismatched_total Divergent shadow comparisons.\n# TYPE migration_shadow_mismatched_total counter\nmigration_shadow_mismatched_total %d\n", r.shadowMismatched.Load())
	fmt.Fprintf(&b, "# HELP migration_shadow_queue_depth Current shadow worker queue depth.\n# TYPE migration_shadow_queue_depth gauge\nmigration_shadow_queue_depth %d\n", r.shadowQueueDepth.Load())
	fmt.Fprintf(&b, "# HELP migration_circuit_breaker_trips_total Automatic canary rollbacks triggered.\n# TYPE migration_circuit_breaker_trips_total counter\nmigration_circuit_breaker_trips_total %d\n", r.breakerTrips.Load())
	fmt.Fprintf(&b, "# HELP migration_backfill_rows_total Historical records verified by chunked backfill.\n# TYPE migration_backfill_rows_total counter\nmigration_backfill_rows_total %d\n", r.backfillRows.Load())
	return b.String()
}
