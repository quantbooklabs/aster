package main

import (
	"encoding/json"
	"testing"
)

// Real payloads captured live from wss://fstream.asterdex-testnet.com/ws
// during phase 4 development (see TASKS.md phase 4 verification notes).
const (
	sampleDepthEventJSON = `{"e":"depthUpdate","E":1786956969984,"T":1786956969936,"s":"BTCUSDT","U":14879535506,"u":14879535530,"pu":14879534637,"b":[["63359.80","53.588"],["63359.70","13.253"],["63359.60","15.066"],["63359.50","14.674"],["63359.40","13.585"]],"a":[["63359.90","53.731"],["63360.00","15.313"],["63360.10","13.927"],["63360.20","13.236"],["63360.30","14.317"]]}`
	sampleAggTradeJSON   = `{"e":"aggTrade","E":1786956970413,"a":24484321,"s":"BTCUSDT","p":"63359.80","q":"0.010","f":178574752,"l":178574752,"T":1786956970256,"m":true}`
	// Schema per https://asterdex.github.io/aster-api-website/futures-v3/websocket-market-streams/#mark-price-stream.
	sampleMarkPriceJSON = `{"e":"markPriceUpdate","E":1786956970413,"s":"BTCUSDT","p":"63361.42000000","i":"63358.10000000","P":"63340.00000000","r":"0.00010000","T":1786985600000}`
)

func TestParseDepthEventFromRealPayload(t *testing.T) {
	var ev asterDepthEvent
	if err := json.Unmarshal([]byte(sampleDepthEventJSON), &ev); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if ev.EventType != "depthUpdate" || ev.Symbol != "BTCUSDT" {
		t.Errorf("ev = %+v, want EventType=depthUpdate Symbol=BTCUSDT", ev)
	}
	if len(ev.Bids) != 5 || len(ev.Asks) != 5 {
		t.Fatalf("levels = %d bids, %d asks, want 5/5", len(ev.Bids), len(ev.Asks))
	}
	if ev.Bids[0][0] != "63359.80" || ev.Bids[0][1] != "53.588" {
		t.Errorf("best bid = %v, want [63359.80 53.588]", ev.Bids[0])
	}
	if ev.Asks[0][0] != "63359.90" || ev.Asks[0][1] != "53.731" {
		t.Errorf("best ask = %v, want [63359.90 53.731]", ev.Asks[0])
	}
}

func TestParseAggTradeFromRealPayload(t *testing.T) {
	var ev asterAggTradeEvent
	if err := json.Unmarshal([]byte(sampleAggTradeJSON), &ev); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if ev.EventType != "aggTrade" || ev.Symbol != "BTCUSDT" {
		t.Errorf("ev = %+v, want EventType=aggTrade Symbol=BTCUSDT", ev)
	}
	if ev.Price != "63359.80" || ev.Qty != "0.010" {
		t.Errorf("price/qty = %s/%s, want 63359.80/0.010", ev.Price, ev.Qty)
	}
	if ev.TradeID != 24484321 {
		t.Errorf("TradeID = %d, want 24484321", ev.TradeID)
	}
	if !ev.IsBuyerMaker {
		t.Error("IsBuyerMaker = false, want true")
	}
}

func TestParseMarkPriceEventFromRealPayload(t *testing.T) {
	var ev asterMarkPriceEvent
	if err := json.Unmarshal([]byte(sampleMarkPriceJSON), &ev); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if ev.EventType != "markPriceUpdate" || ev.Symbol != "BTCUSDT" {
		t.Errorf("ev = %+v, want EventType=markPriceUpdate Symbol=BTCUSDT", ev)
	}
	// "p" (mark price) and "P" (estimated settle price) are distinct keys —
	// this asserts encoding/json didn't let one clobber the other via its
	// case-insensitive fallback.
	if ev.MarkPrice != "63361.42000000" {
		t.Errorf("MarkPrice = %q, want 63361.42000000", ev.MarkPrice)
	}
	if ev.EstSettlePrice != "63340.00000000" {
		t.Errorf("EstSettlePrice = %q, want 63340.00000000", ev.EstSettlePrice)
	}
}

func TestDispatchRoutesBySymbolAndType(t *testing.T) {
	w := &asterWS{}
	depthCh := make(chan asterDepthEvent, 1)
	tradeCh := make(chan asterAggTradeEvent, 1)
	w.subscribeDepth("BTCUSDT", depthCh)
	w.subscribeAggTrade("BTCUSDT", tradeCh)

	w.dispatch([]byte(sampleDepthEventJSON))
	select {
	case ev := <-depthCh:
		if ev.Symbol != "BTCUSDT" {
			t.Errorf("depth event symbol = %q, want BTCUSDT", ev.Symbol)
		}
	default:
		t.Error("expected a depth event on depthCh")
	}
	select {
	case <-tradeCh:
		t.Error("depthUpdate should not be delivered to the trade channel")
	default:
	}

	w.dispatch([]byte(sampleAggTradeJSON))
	select {
	case ev := <-tradeCh:
		if ev.Symbol != "BTCUSDT" {
			t.Errorf("trade event symbol = %q, want BTCUSDT", ev.Symbol)
		}
	default:
		t.Error("expected an aggTrade event on tradeCh")
	}
}

func TestDispatchFansOutMarkPriceToAllSubscribersOfSameSymbol(t *testing.T) {
	w := &asterWS{}
	chA := make(chan asterMarkPriceEvent, 1)
	chB := make(chan asterMarkPriceEvent, 1)
	w.subscribeMarkPrice("BTCUSDT", chA) // e.g. account 1's position publisher
	w.subscribeMarkPrice("BTCUSDT", chB) // e.g. account 2's position publisher, same symbol

	w.dispatch([]byte(sampleMarkPriceJSON))

	for name, ch := range map[string]chan asterMarkPriceEvent{"chA": chA, "chB": chB} {
		select {
		case ev := <-ch:
			if ev.Symbol != "BTCUSDT" || ev.MarkPrice != "63361.42000000" {
				t.Errorf("%s got %+v, want Symbol=BTCUSDT MarkPrice=63361.42000000", name, ev)
			}
		default:
			t.Errorf("expected %s to receive the fanned-out markPrice event", name)
		}
	}
}

func TestDispatchIgnoresUnknownSymbolAndSubscribeAck(t *testing.T) {
	w := &asterWS{}
	ch := make(chan asterDepthEvent, 1)
	w.subscribeDepth("ETHUSDT", ch) // different symbol than the sample payload

	w.dispatch([]byte(sampleDepthEventJSON)) // BTCUSDT — should not match ETHUSDT sub
	select {
	case <-ch:
		t.Error("should not receive event for unsubscribed symbol")
	default:
	}

	// Should not panic on a SUBSCRIBE ack frame (no "e" field).
	w.dispatch([]byte(`{"id":1,"result":null}`))
}

func TestBookDepthLevel(t *testing.T) {
	cases := []struct {
		in, want int
	}{
		{0, 5}, {1, 5}, {5, 5},
		{6, 10}, {10, 10},
		{11, 20}, {20, 20}, {100, 20},
	}
	for _, tc := range cases {
		if got := bookDepthLevel(tc.in); got != tc.want {
			t.Errorf("bookDepthLevel(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestNewAsterWSClampsDepth(t *testing.T) {
	w := newAsterWS(&Config{ReconnectBaseMs: 500, ReconnectMaxMs: 30000}, 7, nil)
	if w.depth != 10 {
		t.Errorf("newAsterWS(depth=7).depth = %d, want 10 (clamped)", w.depth)
	}
}

func TestStreamNames(t *testing.T) {
	depthSubs := []depthSub{{asterSymbol: "BTCUSDT"}, {asterSymbol: "ETHUSDT"}}
	tradeSubs := []tradeSub{{asterSymbol: "BTCUSDT"}}
	markPriceSubs := []markPriceSub{{asterSymbol: "BTCUSDT"}}

	got := streamNames(depthSubs, tradeSubs, markPriceSubs, 20)
	want := []string{"btcusdt@depth20@100ms", "ethusdt@depth20@100ms", "btcusdt@aggTrade", "btcusdt@markPrice@1s"}
	if len(got) != len(want) {
		t.Fatalf("streamNames() = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("streamNames()[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestStreamNamesDedupesMarkPriceSymbols(t *testing.T) {
	// Two accounts trading the same symbol must not double-subscribe.
	markPriceSubs := []markPriceSub{{asterSymbol: "BTCUSDT"}, {asterSymbol: "BTCUSDT"}}

	got := streamNames(nil, nil, markPriceSubs, 20)
	want := []string{"btcusdt@markPrice@1s"}
	if len(got) != len(want) || got[0] != want[0] {
		t.Errorf("streamNames() = %v, want %v (deduped)", got, want)
	}
}

func TestStreamNamesEmpty(t *testing.T) {
	if got := streamNames(nil, nil, nil, 20); len(got) != 0 {
		t.Errorf("streamNames(nil, nil, nil, 20) = %v, want empty", got)
	}
}
