package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

var testCfg = &Config{Venue: "aster", Name: "aster"}
var testSym = SymbolConfig{AsterSymbol: "BTCUSDT", Symbol: "BTC-USDT"}

func TestBuildDepthEnvelopes(t *testing.T) {
	var ev asterDepthEvent
	if err := json.Unmarshal([]byte(sampleDepthEventJSON), &ev); err != nil {
		t.Fatalf("unmarshal sample: %v", err)
	}

	snapshot, ticker, mid, ok := buildDepthEnvelopes(testCfg, testSym, ev)
	if !ok {
		t.Fatal("buildDepthEnvelopes returned ok=false for a valid sample")
	}
	if wantMid := (63359.80 + 63359.90) / 2; mid < wantMid-1e-9 || mid > wantMid+1e-9 {
		t.Errorf("returned mid = %v, want %v", mid, wantMid)
	}

	if snapshot.Type != TypeSnapshot {
		t.Errorf("snapshot.Type = %q, want %q", snapshot.Type, TypeSnapshot)
	}
	wantTopic := "market.aster.BTC-USDT"
	if snapshot.Topic != wantTopic {
		t.Errorf("snapshot.Topic = %q, want %q", snapshot.Topic, wantTopic)
	}
	var snapPayload SnapshotPayload
	if err := json.Unmarshal(snapshot.Payload, &snapPayload); err != nil {
		t.Fatalf("unmarshal snapshot payload: %v", err)
	}
	if snapPayload.Symbol != "BTC-USDT" {
		t.Errorf("snapshot payload symbol = %q, want BTC-USDT", snapPayload.Symbol)
	}
	if len(snapPayload.Book) != 10 { // 5 bids + 5 asks
		t.Fatalf("snapshot book len = %d, want 10", len(snapPayload.Book))
	}
	if snapPayload.Book[0].Side != "bid" || snapPayload.Book[0].Price != 63359.80 {
		t.Errorf("first level = %+v, want best bid 63359.80", snapPayload.Book[0])
	}
	if snapPayload.Book[5].Side != "ask" || snapPayload.Book[5].Price != 63359.90 {
		t.Errorf("6th level = %+v, want best ask 63359.90", snapPayload.Book[5])
	}

	if ticker.Type != TypeTicker {
		t.Errorf("ticker.Type = %q, want %q", ticker.Type, TypeTicker)
	}
	if ticker.Topic != wantTopic {
		t.Errorf("ticker.Topic = %q, want %q", ticker.Topic, wantTopic)
	}
	var tickerPayload TickerPayload
	if err := json.Unmarshal(ticker.Payload, &tickerPayload); err != nil {
		t.Fatalf("unmarshal ticker payload: %v", err)
	}
	if tickerPayload.BestBid != 63359.80 {
		t.Errorf("BestBid = %v, want 63359.80", tickerPayload.BestBid)
	}
	if tickerPayload.BestAsk != 63359.90 {
		t.Errorf("BestAsk = %v, want 63359.90", tickerPayload.BestAsk)
	}
	wantMid := (63359.80 + 63359.90) / 2
	if diff := tickerPayload.Price - wantMid; diff > 1e-9 || diff < -1e-9 {
		t.Errorf("Price (mid) = %v, want %v", tickerPayload.Price, wantMid)
	}
}

func TestBuildDepthEnvelopesEmptyBothSides(t *testing.T) {
	_, _, _, ok := buildDepthEnvelopes(testCfg, testSym, asterDepthEvent{Symbol: "BTCUSDT"})
	if ok {
		t.Error("expected ok=false when both sides are empty")
	}
}

func TestBuildDepthEnvelopesOneSideOnly(t *testing.T) {
	ev := asterDepthEvent{
		Symbol: "BTCUSDT",
		Bids:   []asterDepthLevel{{"100", "1"}},
	}
	snapshot, ticker, mid, ok := buildDepthEnvelopes(testCfg, testSym, ev)
	if !ok {
		t.Fatal("expected ok=true with one side present")
	}
	if mid != 0 {
		t.Errorf("returned mid = %v, want 0 when only one side present", mid)
	}
	var tickerPayload TickerPayload
	json.Unmarshal(ticker.Payload, &tickerPayload)
	if tickerPayload.Price != 0 {
		t.Errorf("mid price should be 0 when only one side present, got %v", tickerPayload.Price)
	}
	var snapPayload SnapshotPayload
	json.Unmarshal(snapshot.Payload, &snapPayload)
	if len(snapPayload.Book) != 1 {
		t.Errorf("book len = %d, want 1", len(snapPayload.Book))
	}
}

func TestParseDepthLevelsSkipsUnparseable(t *testing.T) {
	raw := []asterDepthLevel{
		{"100.5", "2.0"},
		{"not-a-number", "1.0"},
		{"101.0", "not-a-number"},
		{"102.0", "3.0"},
	}
	got := parseDepthLevels(raw, "bid")
	if len(got) != 2 {
		t.Fatalf("parseDepthLevels() len = %d, want 2 (skipping malformed entries)", len(got))
	}
	if got[0].Price != 100.5 || got[0].Size != 2.0 || got[0].Side != "bid" {
		t.Errorf("got[0] = %+v", got[0])
	}
	if got[1].Price != 102.0 || got[1].Size != 3.0 {
		t.Errorf("got[1] = %+v", got[1])
	}
}

func TestBuildTradeEnvelope(t *testing.T) {
	var ev asterAggTradeEvent
	if err := json.Unmarshal([]byte(sampleAggTradeJSON), &ev); err != nil {
		t.Fatalf("unmarshal sample: %v", err)
	}

	env, price, ok := buildTradeEnvelope(testCfg, testSym, ev)
	if !ok {
		t.Fatal("buildTradeEnvelope returned ok=false for a valid sample")
	}
	if price != 63359.80 {
		t.Errorf("returned price = %v, want 63359.80", price)
	}
	if env.Type != TypeTrade {
		t.Errorf("Type = %q, want %q", env.Type, TypeTrade)
	}
	wantTopic := "market.aster.BTC-USDT"
	if env.Topic != wantTopic {
		t.Errorf("Topic = %q, want %q", env.Topic, wantTopic)
	}
	var payload TradePayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.Symbol != "BTC-USDT" || payload.Price != 63359.80 || payload.Size != 0.010 {
		t.Errorf("payload = %+v, want Symbol=BTC-USDT Price=63359.80 Size=0.010", payload)
	}
	if payload.TradeID != "24484321" {
		t.Errorf("TradeID = %q, want 24484321", payload.TradeID)
	}
}

func TestBuildTradeEnvelopeInvalidPrice(t *testing.T) {
	_, _, ok := buildTradeEnvelope(testCfg, testSym, asterAggTradeEvent{Price: "not-a-number", Qty: "1.0"})
	if ok {
		t.Error("expected ok=false for unparseable price")
	}
}

// TestRunMarketUpdatesLivePriceFromDepthAndTrade covers runMarket feeding the
// shared livePriceState (the mark-price fallback source for
// runPositionPublisher) alongside its normal envelope publishing.
func TestRunMarketUpdatesLivePriceFromDepthAndTrade(t *testing.T) {
	var depthEv asterDepthEvent
	if err := json.Unmarshal([]byte(sampleDepthEventJSON), &depthEv); err != nil {
		t.Fatalf("unmarshal depth sample: %v", err)
	}
	var tradeEv asterAggTradeEvent
	if err := json.Unmarshal([]byte(sampleAggTradeJSON), &tradeEv); err != nil {
		t.Fatalf("unmarshal trade sample: %v", err)
	}

	depthCh := make(chan asterDepthEvent, 1)
	tradeCh := make(chan asterAggTradeEvent, 1)
	send := make(chan *Envelope, 8)
	live := &livePriceState{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go runMarket(ctx, testCfg, testSym, depthCh, tradeCh, live, send)

	recv := func(wantType string) {
		t.Helper()
		select {
		case env := <-send:
			if env.Type != wantType {
				t.Fatalf("got envelope type %q, want %q", env.Type, wantType)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %s envelope", wantType)
		}
	}

	if got := live.get(); got.mid != 0 || got.last != 0 {
		t.Fatalf("live price before any event = %+v, want zero", got)
	}

	depthCh <- depthEv
	recv(TypeSnapshot)
	recv(TypeTicker)
	got := live.get()
	if wantMid := (63359.80 + 63359.90) / 2; got.mid < wantMid-1e-9 || got.mid > wantMid+1e-9 {
		t.Errorf("live mid after depth event = %v, want %v", got.mid, wantMid)
	}
	if got.midAt.IsZero() {
		t.Error("live midAt not set after depth event")
	}
	if got.last != 0 {
		t.Errorf("live last after depth-only = %v, want 0 (no trade yet)", got.last)
	}

	tradeCh <- tradeEv
	recv(TypeTrade)
	got = live.get()
	if got.last != 63359.80 {
		t.Errorf("live last after aggTrade = %v, want 63359.80", got.last)
	}
	if got.lastAt.IsZero() {
		t.Error("live lastAt not set after aggTrade")
	}
}

// TestLivePriceStateIgnoresNonPositive guards the one-sided-book case: a
// depth event with no mid (0) must not wipe the previous usable mid, and a
// nil receiver must be a safe no-op.
func TestLivePriceStateIgnoresNonPositive(t *testing.T) {
	live := &livePriceState{}
	at := time.Unix(1_700_000_000, 0)
	live.setMid(100, at)
	live.setLast(101, at)
	live.setMid(0, at.Add(time.Second))
	live.setLast(-1, at.Add(time.Second))
	got := live.get()
	if got.mid != 100 || got.last != 101 {
		t.Errorf("after non-positive sets: mid/last = %v/%v, want 100/101 (previous values kept)", got.mid, got.last)
	}
	if !got.midAt.Equal(at) || !got.lastAt.Equal(at) {
		t.Errorf("timestamps moved on ignored sets: midAt=%v lastAt=%v, want %v", got.midAt, got.lastAt, at)
	}

	var nilState *livePriceState
	nilState.setMid(1, at) // must not panic
	nilState.setLast(1, at)
	if got := nilState.get(); got.mid != 0 || got.last != 0 {
		t.Errorf("nil receiver get() = %+v, want zero", got)
	}
}
