package diff

import (
	"slices"
	"testing"
)

func TestCompareGenericJSONExactInt64AndRules(t *testing.T) {
	// Beyond float64 safe integer precision (2^53 = 9007199254740992).
	leg := []byte(`{"id":"1","amount":9007199254740993,"note":"","computed_at":"t1","tags":[{"k":"b"},{"k":"a"}]}`)
	mod := []byte(`{"id":"1","amount":9007199254740994,"note":null,"computed_at":"t2","tags":[{"k":"a"},{"k":"b"}]}`)

	res, err := CompareGenericJSON(leg, mod, EquivalenceRules{
		IgnorePaths:         []string{"$.computed_at"},
		UnorderedArrayPaths: []string{"$.tags"},
		TreatNullEqualEmpty: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Matched {
		t.Fatal("expected exact int64 drift beyond 2^53 to be detected")
	}
	if len(res.FieldDiffs) != 1 || res.FieldDiffs[0].Path != "$.amount" || res.FieldDiffs[0].Kind != "numeric_drift" {
		t.Fatalf("unexpected diffs: %+v", res.FieldDiffs)
	}

	// Tolerance of 1 unit makes the pair equivalent.
	tolRes, err := CompareGenericJSON(leg, mod, EquivalenceRules{
		IgnorePaths:           []string{"$.computed_at"},
		UnorderedArrayPaths:   []string{"$.tags"},
		TreatNullEqualEmpty:   true,
		NumericToleranceCents: 1,
	})
	if err != nil || !tolRes.Matched {
		t.Fatalf("expected match within tolerance=1, got matched=%v err=%v diffs=%+v", tolRes.Matched, err, tolRes.FieldDiffs)
	}
}

func TestCompareGenericJSONInvalidPayloadErrors(t *testing.T) {
	if _, err := CompareGenericJSON([]byte(`{bad`), []byte(`{}`), DefaultRules()); err == nil {
		t.Fatal("expected decode error for invalid legacy JSON")
	}
}

func TestDiscoverVolatilePathsScalarAndUnorderedArray(t *testing.T) {
	pairs := [][2][]byte{
		{
			[]byte(`{"total":100,"request_id":"a1","ts":"2026-01-01T00:00:01Z","items":[{"sku":"X"},{"sku":"Y"}]}`),
			[]byte(`{"total":100,"request_id":"b2","ts":"2026-01-01T00:00:02Z","items":[{"sku":"Y"},{"sku":"X"}]}`),
		},
	}
	rep, err := DiscoverVolatilePaths(pairs)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(rep.SuggestedIgnorePaths, "$.request_id") || !slices.Contains(rep.SuggestedIgnorePaths, "$.ts") {
		t.Fatalf("expected volatile scalars in ignore paths, got %+v", rep)
	}
	if slices.Contains(rep.SuggestedIgnorePaths, "$.total") {
		t.Fatalf("stable field $.total should never be ignored, got %+v", rep)
	}
	if !slices.Contains(rep.SuggestedUnorderedPaths, "$.items") {
		t.Fatalf("expected reordered multiset array in unordered paths, got %+v", rep)
	}
}
