package engines

import (
	"fmt"
	"math/rand"
	"time"
)

var (
	sampleRegions   = []string{"US-WEST", "US-EAST", "EU-CENTRAL", "UK", "CA-ON"}
	sampleTimezones = []string{"America/Los_Angeles", "America/New_York", "Europe/Berlin", "Europe/London", "America/Toronto"}
	sampleSKUs      = []string{"SEAT-ENT", "API-1M", "ADDON-SSO", "STORAGE-TB", "SUPPORT-PREM", "COMPLIANCE-SOC"}
	samplePrices    = []int64{4950, 999, 1255, 2999, 1505, 775, 3333, 815}
	sampleTaxRates  = []int64{825, 875, 750, 1900, 2000, 1300}
)

// GenerateTrafficBatch builds realistic, deterministic-when-seeded enterprise billing
// traffic specifically exercising legacy/modern edge cases (rounding ties, FX fractions,
// stacked promos, UTC vs local day cutoffs, and null vs empty discount fields).
func GenerateTrafficBatch(count int, seed int64) []QuoteRequest {
	rng := rand.New(rand.NewSource(seed))
	out := make([]QuoteRequest, 0, count)
	baseDay := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	for i := 0; i < count; i++ {
		rIdx := rng.Intn(len(sampleRegions))
		currency := "USD"
		fx := int64(1_000_000)
		switch sampleRegions[rIdx] {
		case "EU-CENTRAL":
			currency = "EUR"
			fx = 1_084_327
		case "UK":
			currency = "GBP"
			fx = 1_267_813
		case "CA-ON":
			currency = "CAD"
			fx = 731_459
		}

		// Mix of line counts (1–3 lines) to trigger unordered array + per-line rounding differences.
		lineCount := 1 + rng.Intn(3)
		lines := make([]LineItemInput, 0, lineCount)
		for j := 0; j < lineCount; j++ {
			lines = append(lines, LineItemInput{
				SKU:            sampleSKUs[(i+j*2)%len(sampleSKUs)],
				Quantity:       int64(1 + rng.Intn(7)),
				UnitPriceCents: samplePrices[rng.Intn(len(samplePrices))],
				TaxRateBPS:     sampleTaxRates[rIdx],
			})
		}

		ts := baseDay.Add(time.Duration(rng.Intn(48)) * time.Hour)
		promoExp := ""
		var discountCode *string
		var promoCodes []string

		scenario := i % 10
		switch scenario {
		case 0, 1:
			// Stacking promos triggers discount_ordering_drift.
			promoCodes = []string{"LAUNCH10", "VIP15"}
		case 2:
			// Midnight UTC boundary (02:00 UTC = still previous day in America/Los_Angeles!).
			ts = time.Date(2026, 12, 29, 2, 15, 0, 0, time.UTC)
			rIdx = 0
			currency = "USD"
			fx = 1_000_000
			promoExp = "2026-12-28"
			c := "LAUNCH10"
			discountCode = &c
		case 3:
			// Nil discount code triggers null vs empty coercion drift.
			discountCode = nil
		case 4:
			// Explicit empty string.
			e := ""
			discountCode = &e
		case 5:
			// Force odd-cent tax half-tie scenario (1 unit * $1.00 * 5% = 5 cents; $1.10 * 5% = 5.5 cents tie!).
			lines = []LineItemInput{{SKU: "SEAT-ENT", Quantity: 1, UnitPriceCents: 110, TaxRateBPS: 500}}
			c := "SPRING5"
			discountCode = &c
		case 6:
			// Multi-currency EUR order guaranteed to produce sub-cent FX fraction.
			currency = "EUR"
			fx = 1_084_327
			lines = []LineItemInput{
				{SKU: "API-1M", Quantity: 3, UnitPriceCents: 1337, TaxRateBPS: 1900},
				{SKU: "ADDON-SSO", Quantity: 1, UnitPriceCents: 4999, TaxRateBPS: 1900},
			}
		default:
			c := "SPRING5"
			discountCode = &c
		}

		custIdx := rng.Intn(1000)
		out = append(out, QuoteRequest{
			RequestID:       fmt.Sprintf("req-%d-%04d", seed%100000, i),
			CustomerID:      fmt.Sprintf("cust-%04d", custIdx),
			CustomerEmail:   fmt.Sprintf("billing+%d@customer-%d.example", custIdx, custIdx%20),
			TaxID:           fmt.Sprintf("EIN-84-%07d", 1000000+custIdx),
			Region:          sampleRegions[rIdx],
			Timezone:        sampleTimezones[rIdx],
			Currency:        currency,
			FXRateMicros:    fx,
			Timestamp:       ts,
			DiscountCode:    discountCode,
			PromoCodes:      promoCodes,
			PromoExpiresDay: promoExp,
			Lines:           lines,
		})
	}
	return out
}
