package main

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// incomeEntry is one record of GET /fapi/v3/income.
type incomeEntry struct {
	Symbol     string `json:"symbol"`
	IncomeType string `json:"incomeType"`
	Income     string `json:"income"`
	Time       int64  `json:"time"`
	TranID     any    `json:"tranId"`
}

// key uniquely identifies the entry for de-duplication across polls.
func (e incomeEntry) key() string {
	return fmt.Sprintf("%v|%s|%d", e.TranID, e.Symbol, e.Time)
}

// fetchFundingIncome returns FUNDING_FEE income records at or after startMs.
func (c *exchangeClient) fetchFundingIncome(ctx context.Context, startMs int64) ([]incomeEntry, error) {
	params := []kv{
		{"incomeType", "FUNDING_FEE"},
		{"startTime", strconv.FormatInt(startMs, 10)},
		{"limit", "1000"},
	}
	var out []incomeEntry
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v3/income", params, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// fundingLookback bounds the initial funding-history seed.
const fundingLookback = 7 * 24 * time.Hour

// fundingTracker accumulates realised funding per symbol from income records
// and remembers the latest mark-price-stream funding rate / settlement time.
// Owned by the position publisher goroutine; not concurrency-safe.
type fundingTracker struct {
	paid map[string]float64 // quantbook symbol → signed funding since last flat
	seen map[string]bool    // income entries already counted
	rate map[string]fundingSnap
}

type fundingSnap struct {
	rate     float64
	nextTime int64
}

func newFundingTracker() *fundingTracker {
	return &fundingTracker{
		paid: map[string]float64{},
		seen: map[string]bool{},
		rate: map[string]fundingSnap{},
	}
}

// addIncome folds new FUNDING_FEE records in. asterToQB maps wire symbols to
// quantbook symbols.
func (f *fundingTracker) addIncome(entries []incomeEntry, asterToQB map[string]string) {
	for _, e := range entries {
		if e.IncomeType != "FUNDING_FEE" {
			continue
		}
		k := e.key()
		if f.seen[k] {
			continue
		}
		sym, ok := asterToQB[e.Symbol]
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(e.Income, 64)
		if err != nil {
			continue
		}
		f.seen[k] = true
		f.paid[sym] += v
	}
}

// setRate records the funding rate and next settlement time from a mark
// price stream event.
func (f *fundingTracker) setRate(symbol string, ev asterMarkPriceEvent) {
	r, err := strconv.ParseFloat(ev.FundingRate, 64)
	if err != nil || ev.NextFundingTime <= 0 {
		return
	}
	f.rate[symbol] = fundingSnap{rate: r, nextTime: ev.NextFundingTime}
}

// fundingAmount is the estimated signed amount a position receives (+) or
// pays (-) at the next settlement. Longs pay when rate > 0.
func fundingAmount(side string, size, price, rate float64) float64 {
	switch side {
	case "long":
		return -size * price * rate
	case "short":
		return size * price * rate
	}
	return 0
}

// decorate sets p's funding fields from the tracker. A flat position resets
// its realised-funding total (mirroring the fee ledger's "since last flat").
func (f *fundingTracker) decorate(p *PositionPayload) {
	if p.Side == "flat" || p.Size == 0 {
		f.paid[p.Symbol] = 0
		p.Funding, p.FundingRate, p.NextFundingTime, p.NextFundingAmount = 0, 0, 0, 0
		return
	}
	p.Funding = f.paid[p.Symbol]
	if s, ok := f.rate[p.Symbol]; ok {
		p.FundingRate = s.rate
		p.NextFundingTime = s.nextTime
		p.NextFundingAmount = fundingAmount(p.Side, p.Size, p.MarkPrice, s.rate)
	}
}
