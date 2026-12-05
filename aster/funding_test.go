package main

import (
	"math"
	"testing"
)

func TestFundingAmountSign(t *testing.T) {
	if got := fundingAmount("long", 2, 100, 0.001); math.Abs(got+0.2) > 1e-12 {
		t.Fatalf("long: %v", got)
	}
	if got := fundingAmount("short", 2, 100, 0.001); math.Abs(got-0.2) > 1e-12 {
		t.Fatalf("short: %v", got)
	}
}

func TestFundingTracker(t *testing.T) {
	f := newFundingTracker()
	m := map[string]string{"BTCUSDT": "BTC-PERP"}
	e := []incomeEntry{
		{Symbol: "BTCUSDT", IncomeType: "FUNDING_FEE", Income: "-1.5", Time: 1, TranID: 7},
		{Symbol: "BTCUSDT", IncomeType: "COMMISSION", Income: "-9", Time: 2, TranID: 8},
	}
	f.addIncome(e, m)
	f.addIncome(e, m) // duplicates ignored
	f.setRate("BTC-PERP", asterMarkPriceEvent{FundingRate: "0.0001", NextFundingTime: 5000})
	p := &PositionPayload{Symbol: "BTC-PERP", Side: "long", Size: 1, MarkPrice: 100}
	f.decorate(p)
	if p.Funding != -1.5 || p.NextFundingTime != 5000 || math.Abs(p.NextFundingAmount+0.01) > 1e-12 {
		t.Fatalf("unexpected %+v", p)
	}
	flat := &PositionPayload{Symbol: "BTC-PERP", Side: "flat"}
	f.decorate(flat)
	if f.paid["BTC-PERP"] != 0 {
		t.Fatal("flat should reset realised funding")
	}
}
