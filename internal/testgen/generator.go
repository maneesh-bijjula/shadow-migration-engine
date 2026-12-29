package testgen

import (
	"fmt"
	"regexp"
	"strings"
)

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9]+`)

// GenerateGoRegressionTest emits a runnable, table-driven Go test reproducing a discovered
// shadow-diff cluster so engineers can lock parity fixes into CI permanently.
func GenerateGoRegressionTest(signature, label, category, sampleReqJSON, sampleLegacyJSON string) string {
	cleanName := strings.Trim(nonAlnum.ReplaceAllString(category, "_"), "_")
	if cleanName == "" {
		cleanName = "Cluster"
	}
	// Pascal-ish test suffix
	parts := strings.Split(cleanName, "_")
	var sb strings.Builder
	for _, p := range parts {
		if p != "" {
			sb.WriteString(strings.ToUpper(p[:1]) + p[1:])
		}
	}
	sigSuffix := strings.TrimPrefix(signature, "sig-")
	if len(sigSuffix) > 6 {
		sigSuffix = sigSuffix[:6]
	}
	funcName := "TestParity_" + sb.String()
	if sigSuffix != "" {
		funcName += "_" + sigSuffix
	}

	return fmt.Sprintf(`package engines_test

import (
	"encoding/json"
	"testing"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/diff"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
)

// Auto-generated from shadow-diff cluster %s (%s).
func %s(t *testing.T) {
	t.Parallel()

	rawReq := %q
	var req engines.QuoteRequest
	if err := json.Unmarshal([]byte(rawReq), &req); err != nil {
		t.Fatalf("unmarshal captured request: %%v", err)
	}

	rawLegacy := %q
	var expectedLegacy engines.QuoteResponse
	if err := json.Unmarshal([]byte(rawLegacy), &expectedLegacy); err != nil {
		t.Fatalf("unmarshal legacy snapshot: %%v", err)
	}

	gotModern := engines.EvaluateModern(req, engines.AllParityEnabled())
	cmp := diff.CompareResponses(expectedLegacy, gotModern, diff.DefaultRules())
	if !cmp.Matched {
		t.Fatalf("expected full parity for cluster %s, got category=%%s diffs=%%+v", cmp.Category, cmp.FieldDiffs)
	}
}
`, signature, label, funcName, sampleReqJSON, sampleLegacyJSON, signature)
}
