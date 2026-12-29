package engines

import (
	"time"
)

// ParityFlags let migration engineers converge the Modern engine to match approved Legacy
// behaviors one quirk at a time during live shadow testing without redeploying code.
type ParityFlags struct {
	MatchRoundHalfUp      bool `json:"match_round_half_up"`
	MatchUTCCutoff        bool `json:"match_utc_cutoff"`
	MatchNullDiscountCode bool `json:"match_null_discount_code"`
	MatchCompoundDiscount bool `json:"match_compound_discount"`
	MatchFXTruncation     bool `json:"match_fx_truncation"`
	MatchLineTaxRounding  bool `json:"match_line_tax_rounding"`
	InjectV2Regression    bool `json:"inject_v2_regression"`
	InjectV2LatencyMS     int  `json:"inject_v2_latency_ms"`
}

func AllParityEnabled() ParityFlags {
	return ParityFlags{
		MatchRoundHalfUp:      true,
		MatchUTCCutoff:        true,
		MatchNullDiscountCode: true,
		MatchCompoundDiscount: true,
		MatchFXTruncation:     true,
		MatchLineTaxRounding:  true,
		InjectV2Regression:    false,
	}
}

type LineItemInput struct {
	SKU            string `json:"sku"`
	Quantity       int64  `json:"quantity"`
	UnitPriceCents int64  `json:"unit_price_cents"`
	TaxRateBPS     int64  `json:"tax_rate_bps"` // basis points: 825 = 8.25%
}

type QuoteRequest struct {
	RequestID       string          `json:"request_id"`
	CustomerID      string          `json:"customer_id"`
	CustomerEmail   string          `json:"customer_email,omitempty"`
	TaxID           string          `json:"tax_id,omitempty"`
	Region          string          `json:"region"`
	Timezone        string          `json:"timezone"`
	Currency        string          `json:"currency"` // USD, EUR, GBP, CAD
	FXRateMicros    int64           `json:"fx_rate_micros"` // 1_000_000 = 1.00 USD
	Timestamp       time.Time       `json:"timestamp"`
	DiscountCode    *string         `json:"discount_code"` // nil = omitted, "" = empty string
	PromoCodes      []string        `json:"promo_codes,omitempty"`
	PromoExpiresDay string          `json:"promo_expires_day,omitempty"` // YYYY-MM-DD
	Lines           []LineItemInput `json:"lines"`
}

type TaxLineOutput struct {
	SKU      string `json:"sku"`
	TaxCents int64  `json:"tax_cents"`
}

type QuoteResponse struct {
	RequestID       string          `json:"request_id"`
	EngineVersion   string          `json:"engine_version"`
	Currency        string          `json:"currency"`
	SubtotalCents   int64           `json:"subtotal_cents"`
	DiscountCents   int64           `json:"discount_cents"`
	TaxCents        int64           `json:"tax_cents"`
	TotalCents      int64           `json:"total_cents"`
	SettledUSDCents int64           `json:"settled_usd_cents"`
	DiscountApplied *bool           `json:"discount_applied"`
	PromoCodeUsed   *string         `json:"promo_code_used"`
	TaxLines        []TaxLineOutput `json:"tax_lines"`
	ComputedAt      string          `json:"computed_at"`
	ErrorMessage    string          `json:"error_message,omitempty"`
}

// roundHalfUp rounds num/den (den > 0) half away from zero.
func roundHalfUp(num, den int64) int64 {
	if den <= 0 {
		return 0
	}
	if num >= 0 {
		return (num + den/2) / den
	}
	return -((-num + den/2) / den)
}

// roundHalfEven implements banker's rounding (IEEE 754 round-half-to-even).
func roundHalfEven(num, den int64) int64 {
	if den <= 0 {
		return 0
	}
	neg := num < 0
	if neg {
		num = -num
	}
	q := num / den
	r := num % den
	twice := r * 2
	if twice > den || (twice == den && q%2 == 1) {
		q++
	}
	if neg {
		return -q
	}
	return q
}

func promoPctBPS(code string) int64 {
	switch code {
	case "LAUNCH10":
		return 1000 // 10%
	case "VIP15":
		return 1500 // 15%
	case "SPRING5":
		return 500 // 5%
	case "ENTERPRISE20":
		return 2000 // 20%
	default:
		return 0
	}
}

func sortTaxLinesLegacy(lines []TaxLineOutput) []TaxLineOutput {
	// Preserves request order; modern engine sorts deterministically by SKU.
	out := make([]TaxLineOutput, len(lines))
	copy(out, lines)
	return out
}

func normalizeFX(fxMicros int64) int64 {
	if fxMicros <= 0 {
		return 1_000_000
	}
	return fxMicros
}
