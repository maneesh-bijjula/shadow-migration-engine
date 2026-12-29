package engines

import (
	"time"
)

// EvaluateLegacy simulates a 15-year-old production billing engine carrying authentic
// historical quirks (round-half-up, UTC cutoffs, null coercion, compounding discounts,
// sub-cent FX truncation, and per-line tax rounding).
func EvaluateLegacy(req QuoteRequest) QuoteResponse {
	var subtotal int64
	for _, ln := range req.Lines {
		if ln.Quantity > 0 && ln.UnitPriceCents > 0 {
			subtotal += ln.Quantity * ln.UnitPriceCents
		}
	}

	// Legacy quirk 1: compares promo expiry strictly in UTC date.
	dayUTC := req.Timestamp.UTC().Format("2006-01-02")
	promoValid := req.PromoExpiresDay == "" || dayUTC <= req.PromoExpiresDay

	// Legacy quirk 2: compounds multiple promo codes sequentially (multiplicative).
	var discount int64
	var promoUsed *string
	applied := false
	if promoValid {
		remaining := subtotal
		for _, code := range req.PromoCodes {
			bps := promoPctBPS(code)
			if bps <= 0 {
				continue
			}
			d := roundHalfUp(remaining*bps, 10_000)
			discount += d
			remaining -= d
			applied = true
			if promoUsed == nil {
				c := code
				promoUsed = &c
			}
		}
		if req.DiscountCode != nil && *req.DiscountCode != "" {
			if bps := promoPctBPS(*req.DiscountCode); bps > 0 {
				d := roundHalfUp(remaining*bps, 10_000)
				discount += d
				remaining -= d
				applied = true
				if promoUsed == nil {
					c := *req.DiscountCode
					promoUsed = &c
				}
			}
		}
	}
	if discount > subtotal {
		discount = subtotal
	}
	taxable := subtotal - discount

	// Legacy quirk 3: rounds tax independently per line (using round-half-up).
	taxLines := make([]TaxLineOutput, 0, len(req.Lines))
	var taxTotal int64
	for _, ln := range req.Lines {
		lineGross := ln.Quantity * ln.UnitPriceCents
		var lineTaxable int64
		if subtotal > 0 {
			lineTaxable = roundHalfUp(lineGross*taxable, subtotal)
		}
		lt := roundHalfUp(lineTaxable*ln.TaxRateBPS, 10_000)
		taxTotal += lt
		taxLines = append(taxLines, TaxLineOutput{SKU: ln.SKU, TaxCents: lt})
	}

	total := taxable + taxTotal

	// Legacy quirk 4: truncates sub-cent FX remainder instead of rounding.
	fx := normalizeFX(req.FXRateMicros)
	settledUSD := (total * fx) / 1_000_000

	// Legacy quirk 5: coerces nil discount_code to non-nil false + "" string.
	var discountAppliedPtr *bool
	b := applied
	discountAppliedPtr = &b
	if promoUsed == nil {
		empty := ""
		promoUsed = &empty
	}

	return QuoteResponse{
		RequestID:       req.RequestID,
		EngineVersion:   "legacy-v1.14",
		Currency:        req.Currency,
		SubtotalCents:   subtotal,
		DiscountCents:   discount,
		TaxCents:        taxTotal,
		TotalCents:      total,
		SettledUSDCents: settledUSD,
		DiscountApplied: discountAppliedPtr,
		PromoCodeUsed:   promoUsed,
		TaxLines:        sortTaxLinesLegacy(taxLines),
		ComputedAt:      time.Now().UTC().Format(time.RFC3339Nano),
	}
}
