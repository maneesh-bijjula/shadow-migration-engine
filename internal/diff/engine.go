package diff

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/engines"
)

type EquivalenceRules struct {
	IgnorePaths           []string `json:"ignore_paths"`
	NumericToleranceCents int64    `json:"numeric_tolerance_cents"`
	TreatNullEqualEmpty   bool     `json:"treat_null_equal_empty"`
	UnorderedArrayPaths   []string `json:"unordered_array_paths"`
}

func DefaultRules() EquivalenceRules {
	return EquivalenceRules{
		IgnorePaths:           []string{"$.computed_at", "$.engine_version", "$.request_id"},
		NumericToleranceCents: 0,
		TreatNullEqualEmpty:   false,
		UnorderedArrayPaths:   []string{"$.tax_lines"},
	}
}

type FieldDiff struct {
	Path      string `json:"path"`
	Legacy    any    `json:"legacy"`
	Modern    any    `json:"modern"`
	Kind      string `json:"kind"` // value_changed, numeric_drift, null_mismatch, type_mismatch, missing_field
	DeltaNum  *int64 `json:"delta_num,omitempty"`
}

type ComparisonResult struct {
	Matched          bool        `json:"matched"`
	ClusterSignature string      `json:"cluster_signature"`
	ClusterLabel     string      `json:"cluster_label"`
	Category         string      `json:"category"`
	DollarDriftCents int64       `json:"dollar_drift_cents"`
	FieldDiffs       []FieldDiff `json:"field_diffs"`
}

// RedactRequest strips PII before persisting shadow payloads for debugging and test export.
func RedactRequest(req engines.QuoteRequest) engines.QuoteRequest {
	red := req
	if red.CustomerEmail != "" {
		red.CustomerEmail = maskEmail(red.CustomerEmail)
	}
	if red.TaxID != "" {
		if len(red.TaxID) > 4 {
			red.TaxID = strings.Repeat("*", len(red.TaxID)-4) + red.TaxID[len(red.TaxID)-4:]
		} else {
			red.TaxID = "****"
		}
	}
	return red
}

func maskEmail(email string) string {
	parts := strings.SplitN(email, "@", 2)
	if len(parts) != 2 {
		return "***"
	}
	local := parts[0]
	if len(local) <= 1 {
		return "*@" + parts[1]
	}
	return local[:1] + "***@" + parts[1]
}

// CompareResponses runs canonical recursive JSON comparison honoring EquivalenceRules,
// calculates exact minor-unit dollar drift, and assigns a deterministic root-cause signature.
func CompareResponses(legacy, modern engines.QuoteResponse, rules EquivalenceRules) ComparisonResult {
	lRaw, err1 := toGenericMap(legacy)
	mRaw, err2 := toGenericMap(modern)
	if err1 != nil || err2 != nil {
		return ComparisonResult{
			Matched:          false,
			ClusterSignature: hashSig("serialization_error"),
			ClusterLabel:     "Serialization Error",
			Category:         "serialization_error",
			FieldDiffs:       []FieldDiff{{Path: "$", Legacy: err1, Modern: err2, Kind: "type_mismatch"}},
		}
	}

	ignoreSet := make(map[string]struct{}, len(rules.IgnorePaths))
	for _, p := range rules.IgnorePaths {
		ignoreSet[strings.TrimSpace(p)] = struct{}{}
	}
	unorderedSet := make(map[string]struct{}, len(rules.UnorderedArrayPaths))
	for _, p := range rules.UnorderedArrayPaths {
		unorderedSet[strings.TrimSpace(p)] = struct{}{}
	}

	var diffs []FieldDiff
	compareNode("$", lRaw, mRaw, ignoreSet, unorderedSet, rules, &diffs)

	if len(diffs) == 0 {
		return ComparisonResult{Matched: true}
	}

	sort.Slice(diffs, func(i, j int) bool {
		return diffs[i].Path < diffs[j].Path
	})

	drift := absInt64(modern.TotalCents - legacy.TotalCents)
	if usdDrift := absInt64(modern.SettledUSDCents - legacy.SettledUSDCents); usdDrift > drift {
		drift = usdDrift
	}

	category, label := classifyCluster(diffs)
	paths := make([]string, 0, len(diffs))
	for _, d := range diffs {
		paths = append(paths, fmt.Sprintf("%s:%s", d.Path, d.Kind))
	}
	sig := hashSig(category + "|" + strings.Join(paths, ","))

	return ComparisonResult{
		Matched:          false,
		ClusterSignature: sig,
		ClusterLabel:     label,
		Category:         category,
		DollarDriftCents: drift,
		FieldDiffs:       diffs,
	}
}

func toGenericMap(v any) (any, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func compareNode(
	path string,
	lVal, mVal any,
	ignoreSet, unorderedSet map[string]struct{},
	rules EquivalenceRules,
	out *[]FieldDiff,
) {
	if _, skip := ignoreSet[path]; skip {
		return
	}

	if rules.TreatNullEqualEmpty {
		if isNullOrEmpty(lVal) && isNullOrEmpty(mVal) {
			return
		}
	}

	if lVal == nil && mVal == nil {
		return
	}
	if lVal == nil || mVal == nil {
		*out = append(*out, FieldDiff{Path: path, Legacy: lVal, Modern: mVal, Kind: "null_mismatch"})
		return
	}

	switch lv := lVal.(type) {
	case float64:
		mv, ok := mVal.(float64)
		if !ok {
			*out = append(*out, FieldDiff{Path: path, Legacy: lVal, Modern: mVal, Kind: "type_mismatch"})
			return
		}
		if lv == mv {
			return
		}
		delta := int64(math.Round(mv - lv))
		if absInt64(delta) <= rules.NumericToleranceCents {
			return
		}
		*out = append(*out, FieldDiff{
			Path:     path,
			Legacy:   int64(math.Round(lv)),
			Modern:   int64(math.Round(mv)),
			Kind:     "numeric_drift",
			DeltaNum: &delta,
		})
	case bool:
		mv, ok := mVal.(bool)
		if !ok {
			*out = append(*out, FieldDiff{Path: path, Legacy: lVal, Modern: mVal, Kind: "type_mismatch"})
			return
		}
		if lv != mv {
			*out = append(*out, FieldDiff{Path: path, Legacy: lv, Modern: mv, Kind: "value_changed"})
		}
	case string:
		mv, ok := mVal.(string)
		if !ok {
			*out = append(*out, FieldDiff{Path: path, Legacy: lVal, Modern: mVal, Kind: "type_mismatch"})
			return
		}
		if lv != mv {
			*out = append(*out, FieldDiff{Path: path, Legacy: lv, Modern: mv, Kind: "value_changed"})
		}
	case map[string]any:
		mv, ok := mVal.(map[string]any)
		if !ok {
			*out = append(*out, FieldDiff{Path: path, Legacy: lVal, Modern: mVal, Kind: "type_mismatch"})
			return
		}
		keysMap := make(map[string]struct{}, len(lv)+len(mv))
		for k := range lv {
			keysMap[k] = struct{}{}
		}
		for k := range mv {
			keysMap[k] = struct{}{}
		}
		keys := make([]string, 0, len(keysMap))
		for k := range keysMap {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			subPath := path + "." + k
			lChild, lok := lv[k]
			mChild, mok := mv[k]
			if !lok || !mok {
				if _, skip := ignoreSet[subPath]; skip {
					continue
				}
				*out = append(*out, FieldDiff{Path: subPath, Legacy: lChild, Modern: mChild, Kind: "missing_field"})
				continue
			}
			compareNode(subPath, lChild, mChild, ignoreSet, unorderedSet, rules, out)
		}
	case []any:
		mv, ok := mVal.([]any)
		if !ok {
			*out = append(*out, FieldDiff{Path: path, Legacy: lVal, Modern: mVal, Kind: "type_mismatch"})
			return
		}
		lSlice := lv
		mSlice := mv
		if _, unordered := unorderedSet[path]; unordered {
			lSlice = sortCanonicalSlice(lv)
			mSlice = sortCanonicalSlice(mv)
		}
		if len(lSlice) != len(mSlice) {
			*out = append(*out, FieldDiff{Path: path, Legacy: len(lSlice), Modern: len(mSlice), Kind: "value_changed"})
			return
		}
		for i := range lSlice {
			compareNode(fmt.Sprintf("%s[%d]", path, i), lSlice[i], mSlice[i], ignoreSet, unorderedSet, rules, out)
		}
	default:
		if !reflect.DeepEqual(lVal, mVal) {
			*out = append(*out, FieldDiff{Path: path, Legacy: lVal, Modern: mVal, Kind: "value_changed"})
		}
	}
}

func sortCanonicalSlice(items []any) []any {
	out := make([]any, len(items))
	copy(out, items)
	sort.Slice(out, func(i, j int) bool {
		bi, _ := json.Marshal(out[i])
		bj, _ := json.Marshal(out[j])
		return string(bi) < string(bj)
	})
	return out
}

func isNullOrEmpty(v any) bool {
	if v == nil {
		return true
	}
	if s, ok := v.(string); ok && s == "" {
		return true
	}
	return false
}

func classifyCluster(diffs []FieldDiff) (category, label string) {
	has := make(map[string]bool, len(diffs))
	var maxTaxDelta int64
	var hasSubtotalDelta bool
	var hasDiscountDelta bool
	var hasFXOnly bool

	for _, d := range diffs {
		has[d.Path] = true
		if d.Path == "$.subtotal_cents" {
			hasSubtotalDelta = true
		}
		if d.Path == "$.discount_cents" {
			hasDiscountDelta = true
		}
		if d.Path == "$.tax_cents" && d.DeltaNum != nil {
			maxTaxDelta = absInt64(*d.DeltaNum)
		}
	}

	if hasSubtotalDelta {
		return "v2_subtotal_regression", "Modern Subtotal Regression (Phantom Charge)"
	}
	if has["$.discount_cents"] && has["$.promo_code_used"] {
		return "timezone_or_promo_cutoff", "Timezone Cutoff / Promo Eligibility Drift"
	}
	if hasDiscountDelta {
		return "discount_ordering_drift", "Discount Stacking vs Single-Best Promo Drift"
	}
	if len(diffs) == 1 && has["$.settled_usd_cents"] {
		hasFXOnly = true
	}
	if hasFXOnly {
		return "fx_truncation_drift", "Sub-Cent FX Truncation vs Rounding Drift"
	}
	if has["$.tax_cents"] && !hasDiscountDelta && maxTaxDelta <= 2 {
		return "tax_rounding_granularity", "Tax Rounding / Half-Up vs Banker's Tie Drift"
	}
	if has["$.discount_applied"] || has["$.promo_code_used"] {
		return "null_vs_empty_coercion", "Null vs Empty-String Discount Coercion"
	}
	return "general_payload_drift", "General Payload Equivalence Drift"
}

func hashSig(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return "sig-" + hex.EncodeToString(sum[:6])
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}
