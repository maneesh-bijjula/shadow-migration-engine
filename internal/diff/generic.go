package diff

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
)

// CompareGenericJSON performs exact-number canonical JSON comparison on arbitrary REST
// payloads so the shadow proxy works for any HTTP endpoint, not just billing quotes.
func CompareGenericJSON(legacyRaw, modernRaw []byte, rules EquivalenceRules) (ComparisonResult, error) {
	lNode, err := decodeExact(legacyRaw)
	if err != nil {
		return ComparisonResult{}, fmt.Errorf("decode legacy JSON: %w", err)
	}
	mNode, err := decodeExact(modernRaw)
	if err != nil {
		return ComparisonResult{}, fmt.Errorf("decode modern JSON: %w", err)
	}

	ignoreSet := make(map[string]struct{}, len(rules.IgnorePaths))
	for _, p := range rules.IgnorePaths {
		if t := strings.TrimSpace(p); t != "" {
			ignoreSet[t] = struct{}{}
		}
	}
	unorderedSet := make(map[string]struct{}, len(rules.UnorderedArrayPaths))
	for _, p := range rules.UnorderedArrayPaths {
		if t := strings.TrimSpace(p); t != "" {
			unorderedSet[t] = struct{}{}
		}
	}

	var diffs []FieldDiff
	compareNode("$", lNode, mNode, ignoreSet, unorderedSet, rules, &diffs)
	if len(diffs) == 0 {
		return ComparisonResult{Matched: true}, nil
	}
	sort.Slice(diffs, func(i, j int) bool { return diffs[i].Path < diffs[j].Path })
	var sb strings.Builder
	sb.WriteString("generic_payload_drift|")
	for i, d := range diffs {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(d.Path)
		sb.WriteByte(':')
		sb.WriteString(d.Kind)
	}
	return ComparisonResult{
		Matched:          false,
		ClusterSignature: hashSig(sb.String()),
		ClusterLabel:     "Generic HTTP Payload Equivalence Drift",
		Category:         "generic_payload_drift",
		FieldDiffs:       diffs,
	}, nil
}

// CalibrationReport captures Diffy-style primary-vs-primary noise discovery results.
type CalibrationReport struct {
	PairsChecked            int      `json:"pairs_checked"`
	SuggestedIgnorePaths    []string `json:"suggested_ignore_paths"`
	SuggestedUnorderedPaths []string `json:"suggested_unordered_paths"`
	VolatileFieldCount      int      `json:"volatile_field_count"`
}

// DiscoverVolatilePaths compares pairs of repeated calls to the same primary/legacy service.
// Fields whose value changes across repeated identical calls are proposed as ignore_paths;
// arrays containing identical elements in a different order are proposed as unordered_array_paths.
func DiscoverVolatilePaths(pairs [][2][]byte) (CalibrationReport, error) {
	ignoreSet := make(map[string]struct{})
	unorderedSet := make(map[string]struct{})

	for _, pair := range pairs {
		a, err := decodeExact(pair[0])
		if err != nil {
			return CalibrationReport{}, err
		}
		b, err := decodeExact(pair[1])
		if err != nil {
			return CalibrationReport{}, err
		}
		collectVolatile("$", a, b, ignoreSet, unorderedSet)
	}

	ignores := make([]string, 0, len(ignoreSet))
	for p := range ignoreSet {
		ignores = append(ignores, p)
	}
	sort.Strings(ignores)

	unordered := make([]string, 0, len(unorderedSet))
	for p := range unorderedSet {
		unordered = append(unordered, p)
	}
	sort.Strings(unordered)

	return CalibrationReport{
		PairsChecked:            len(pairs),
		SuggestedIgnorePaths:    ignores,
		SuggestedUnorderedPaths: unordered,
		VolatileFieldCount:      len(ignores) + len(unordered),
	}, nil
}

func collectVolatile(path string, a, b any, ignoreSet, unorderedSet map[string]struct{}) {
	if a == nil && b == nil {
		return
	}
	if a == nil || b == nil {
		ignoreSet[path] = struct{}{}
		return
	}

	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok {
			ignoreSet[path] = struct{}{}
			return
		}
		keys := make(map[string]struct{}, len(av)+len(bv))
		for k := range av {
			keys[k] = struct{}{}
		}
		for k := range bv {
			keys[k] = struct{}{}
		}
		for k := range keys {
			sub := path + "." + k
			ac, aok := av[k]
			bc, bok := bv[k]
			if !aok || !bok {
				ignoreSet[sub] = struct{}{}
				continue
			}
			collectVolatile(sub, ac, bc, ignoreSet, unorderedSet)
		}
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			ignoreSet[path] = struct{}{}
			return
		}
		if reflect.DeepEqual(canonicalJSON(av), canonicalJSON(bv)) {
			return
		}
		// If elements match as a multiset after sorting, recommend unordered array comparison.
		sa := sortCanonicalSlice(av)
		sb := sortCanonicalSlice(bv)
		if reflect.DeepEqual(canonicalJSON(sa), canonicalJSON(sb)) {
			unorderedSet[path] = struct{}{}
			return
		}
		for i := range av {
			collectVolatile(fmt.Sprintf("%s[%d]", path, i), av[i], bv[i], ignoreSet, unorderedSet)
		}
	default:
		if canonicalJSON(a) != canonicalJSON(b) {
			ignoreSet[path] = struct{}{}
		}
	}
}

func decodeExact(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func canonicalJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
