package engines

import (
	"sort"
	"time"
)

// EvaluateModern implements the candidate v2 billing engine using exact banker's rounding,
// customer-local timezone cutoffs, clean null semantics, additive promo caps, and rounded FX.
// ParityFlags allow surgical, config-driven convergence to legacy semantics during rollout.
func EvaluateModern(req QuoteRequest, flags ParityFlags) QuoteResponse {
	if flags.InjectV2LatencyMS > 0 {
		delay := flags.InjectV2LatencyMS
		if delay > 500 {
			delay = 500
		}
		time.Sleep(time.Duration(delay) * time.Millisecond)
	}
	roundFn := roundHalfEven
	if flags.MatchRoundHalfUp {
		roundFn = roundHalfUp
	}

	var subtotal int64
	for _, ln := range req.Lines {
		if ln.Quantity > 0 && ln.UnitPriceCents > 0 {
			subtotal += ln.Quantity * ln.UnitPriceCents
		}
	}

	// Timezone cutoff handling.
	checkTime := req.Timestamp.UTC()
	if !flags.MatchUTCCutoff && req.Timezone != "" {
		if loc, err := time.LoadLocation(req.Timezone); err == nil {
			checkTime = req.Timestamp.In(loc)
		}
	}
	promoValid := req.PromoExpiresDay == "" || checkTime.Format("2006-01-02") <= req.PromoExpiresDay

	var discount int64
	var promoUsed *string
	applied := false
	if promoValid {
		codes := make([]string, 0, len(req.PromoCodes)+1)
		codes = append(codes, req.PromoCodes...)
		if req.DiscountCode != nil && *req.DiscountCode != "" {
			codes = append(codes, *req.DiscountCode)
		}
		if flags.MatchCompoundDiscount {
			remaining := subtotal
			for _, code := range codes {
				bps := promoPctBPS(code)
				if bps <= 0 {
					continue
				}
				d := roundFn(remaining*bps, 10_000)
				discount += d
				remaining -= d
				applied = true
				if promoUsed == nil {
					c := code
					promoUsed = &c
				}
			}
		} else {
			// Modern rule: only the single best valid promo code applies (non-stacking).
			var bestBPS int64
			var bestCode string
			for _, code := range codes {
				if bps := promoPctBPS(code); bps > bestBPS {
					bestBPS = bps
					bestCode = code
				}
			}
			if bestBPS > 0 {
				discount = roundFn(subtotal*bestBPS, 10_000)
				applied = true
				c := bestCode
				promoUsed = &c
			}
		}
	}

	// Simulated broken v2 release (for live canary circuit-breaker testing).
	if flags.InjectV2Regression {
		discount = 0
		subtotal += 1999 // accidental $19.99 phantom surcharge
	}
	if discount > subtotal {
		discount = subtotal
	}
	taxable := subtotal - discount

	// Tax calculation: modern applies blended/aggregate invoice rounding; legacy rounds per line.
	taxLines := make([]TaxLineOutput, 0, len(req.Lines))
	var taxTotal int64
	if flags.MatchLineTaxRounding {
		for _, ln := range req.Lines {
			lineGross := ln.Quantity * ln.UnitPriceCents
			var lineTaxable int64
			if subtotal > 0 {
				lineTaxable = roundFn(lineGross*taxable, subtotal)
			}
			lt := roundFn(lineTaxable*ln.TaxRateBPS, 10_000)
			taxTotal += lt
			taxLines = append(taxLines, TaxLineOutput{SKU: ln.SKU, TaxCents: lt})
		}
	} else {
		var weightedRateNumerator int64
		for _, ln := range req.Lines {
			lineGross := ln.Quantity * ln.UnitPriceCents
			var lineTaxable int64
			if subtotal > 0 {
				lineTaxable = roundFn(lineGross*taxable, subtotal)
			}
			exact := lineTaxable * ln.TaxRateBPS
			weightedRateNumerator += exact
			taxLines = append(taxLines, TaxLineOutput{SKU: ln.SKU, TaxCents: roundFn(exact, 10_000)})
		}
		taxTotal = roundFn(weightedRateNumerator, 10_000)
	}

	sort.Slice(taxLines, func(i, j int) bool {
		return taxLines[i].SKU < taxLines[j].SKU
	})

	total := taxable + taxTotal

	fx := normalizeFX(req.FXRateMicros)
	var settledUSD int64
	if flags.MatchFXTruncation {
		settledUSD = (total * fx) / 1_000_000
	} else {
		settledUSD = roundFn(total*fx, 1_000_000)
	}

	var discountAppliedPtr *bool
	if flags.MatchNullDiscountCode {
		b := applied
		discountAppliedPtr = &b
		if promoUsed == nil {
			empty := ""
			promoUsed = &empty
		}
	} else if req.DiscountCode != nil || len(req.PromoCodes) > 0 {
		b := applied
		discountAppliedPtr = &b
	}

	return QuoteResponse{
		RequestID:       req.RequestID,
		EngineVersion:   "modern-v2.0",
		Currency:        req.Currency,
		SubtotalCents:   subtotal,
		DiscountCents:   discount,
		TaxCents:        taxTotal,
		TotalCents:      total,
		SettledUSDCents: settledUSD,
		DiscountApplied: discountAppliedPtr,
		PromoCodeUsed:   promoUsed,
		TaxLines:        taxLines,
		ComputedAt:      time.Now().UTC().Format(time.RFC3339Nano),
	}
}
