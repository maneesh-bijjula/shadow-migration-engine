package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/metrics"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

type slowModernRT struct {
	delay time.Duration
}

func (s slowModernRT) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host == "modern.slow" {
		time.Sleep(s.delay)
	}
	var q engines.QuoteRequest
	_ = json.NewDecoder(req.Body).Decode(&q)
	out := engines.EvaluateLegacy(q)
	b, _ := json.Marshal(out)
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(b)),
	}, nil
}

func TestStalledShadowNeverBlocksPrimaryAndDropsUnderBackpressure(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, "sqlite://"+filepath.Join(t.TempDir(), "proxy_stall.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	reg := metrics.NewRegistry()
	cfg := config.Config{
		LegacyUpstreamURL: "http://legacy.fast",
		ModernUpstreamURL: "http://modern.slow",
		ShadowWorkers:     1,
		ShadowQueueSize:   1,
		ShadowTimeoutMS:   200,
		UpstreamTimeoutMS: 500,
	}
	r := NewRouter(cfg, st, reg, nil)
	r.SetHTTPClient(&http.Client{Transport: slowModernRT{delay: 120 * time.Millisecond}})
	defer r.Shutdown(context.Background())

	reqs := engines.GenerateTrafficBatch(12, 99)
	t0 := time.Now()
	for _, req := range reqs {
		if _, eng, err := r.HandleQuote(ctx, req); err != nil || eng != "legacy" {
			t.Fatalf("primary failed: eng=%s err=%v", eng, err)
		}
	}
	elapsed := time.Since(t0)
	if elapsed > 200*time.Millisecond {
		t.Fatalf("primary path blocked on slow shadow upstream! 12 primary calls took %v", elapsed)
	}
	snap := reg.Snapshot()
	if snap["shadow_dropped"].(int64) == 0 {
		t.Fatalf("expected backpressure drops when shadow queue=1 and modern sleeps 120ms, got %+v", snap)
	}
}
