package diff_test

import (
	"testing"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
)

func TestParityConvergenceZeroDiffsAndClustering(t *testing.T) {
	t.Parallel()
	batch := engines.GenerateTrafficBatch(250, 42)
	rules := diff.DefaultRules()

	// With default modern flags, multiple distinct legacy quirk clusters must surface.
	clusters := make(map[string]int)
	mismatches := 0
	for _, req := range batch {
		leg := engines.EvaluateLegacy(req)
		mod := engines.EvaluateModern(req, engines.ParityFlags{})
		cmp := diff.CompareResponses(leg, mod, rules)
		if !cmp.Matched {
			mismatches++
			clusters[cmp.Category]++
		}
	}
	if mismatches == 0 {
		t.Fatal("expected divergences with parity flags disabled")
	}
	if len(clusters) < 4 {
		t.Fatalf("expected >=4 distinct root-cause clusters, got %v", clusters)
	}

	// Enabling all parity compatibility flags must converge to 100.0% match rate.
	allOn := engines.AllParityEnabled()
	for _, req := range batch {
		leg := engines.EvaluateLegacy(req)
		mod := engines.EvaluateModern(req, allOn)
		cmp := diff.CompareResponses(leg, mod, rules)
		if !cmp.Matched {
			t.Fatalf("expected full parity on %s, got cat=%s diffs=%+v", req.RequestID, cmp.Category, cmp.FieldDiffs)
		}
	}
}

func TestPIIRedactionAndToleranceRules(t *testing.T) {
	t.Parallel()
	req := engines.GenerateTrafficBatch(1, 9)[0]
	red := diff.RedactRequest(req)
	if red.CustomerEmail == req.CustomerEmail || red.TaxID == req.TaxID {
		t.Fatalf("expected PII masked, got email=%s tax_id=%s", red.CustomerEmail, red.TaxID)
	}

	leg := engines.QuoteResponse{EngineVersion: "v1", TotalCents: 1000, SettledUSDCents: 1000, TaxLines: []engines.TaxLineOutput{{SKU: "B", TaxCents: 2}, {SKU: "A", TaxCents: 1}}}
	mod := engines.QuoteResponse{EngineVersion: "v2", TotalCents: 1001, SettledUSDCents: 1001, TaxLines: []engines.TaxLineOutput{{SKU: "A", TaxCents: 1}, {SKU: "B", TaxCents: 2}}}
	r := diff.DefaultRules()
	r.NumericToleranceCents = 1
	cmp := diff.CompareResponses(leg, mod, r)
	if !cmp.Matched {
		t.Fatalf("expected match within 1-cent tolerance and unordered tax_lines, got %+v", cmp.FieldDiffs)
	}
}

func BenchmarkCompareResponses(b *testing.B) {
	reqs := engines.GenerateTrafficBatch(100, 123)
	rules := diff.DefaultRules()
	legs := make([]engines.QuoteResponse, len(reqs))
	mods := make([]engines.QuoteResponse, len(reqs))
	for i, r := range reqs {
		legs[i] = engines.EvaluateLegacy(r)
		mods[i] = engines.EvaluateModern(r, engines.ParityFlags{})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i % len(reqs)
		_ = diff.CompareResponses(legs[idx], mods[idx], rules)
	}
}

func BenchmarkCompareResponses_GenericJSON(b *testing.B) {
	reqs := engines.GenerateTrafficBatch(100, 123)
	rules := diff.DefaultRules()
	rules.IgnorePaths = append(rules.IgnorePaths, "$.custom_extra")
	legs := make([]engines.QuoteResponse, len(reqs))
	mods := make([]engines.QuoteResponse, len(reqs))
	for i, r := range reqs {
		legs[i] = engines.EvaluateLegacy(r)
		mods[i] = engines.EvaluateModern(r, engines.ParityFlags{})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i % len(reqs)
		_ = diff.CompareResponses(legs[idx], mods[idx], rules)
	}
}
