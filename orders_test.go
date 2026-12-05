package main

import (
	"encoding/json"
	"testing"
	"time"
)

func testOrderManager() (*orderManager, chan *Envelope) {
	sendCh := make(chan *Envelope, 16)
	cfg := &Config{Venue: "aster", Name: "aster"}
	m := &orderManager{
		cfg:       cfg,
		accountID: "a1",
		precision: map[string]SymbolPrecision{"BTC-USDT": {PricePrecision: 1, QuantityPrecision: 3}},
		symbols:   map[string]string{"BTC-USDT": "BTCUSDT"},
		send:      sendCh,
	}
	return m, sendCh
}

func TestBuildUpdateTopicSuffixAndQty(t *testing.T) {
	m, _ := testOrderManager()
	orig := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 10, Status: "new"}

	cases := []struct {
		status       string
		qty          float64
		wantSuffix   string
		wantFilled   float64
		wantLeaves   float64
		wantTerminal bool // informational only, not asserted separately
	}{
		{"open", 10, "open", 0, 0, false},
		{"partial", 4, "filled", 4, 6, false},
		{"filled", 10, "filled", 10, 0, true},
		{"cancelled", 3, "cancelled", 7, 3, true},
	}
	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			env := m.buildUpdate("order.aster.r1.BTC-USDT", orig, tc.status, tc.qty, 0)
			wantTopic := "order.aster.r1.BTC-USDT." + tc.wantSuffix
			if env.Topic != wantTopic {
				t.Errorf("Topic = %q, want %q", env.Topic, wantTopic)
			}
			if !env.Durable || env.TTL != 0 {
				t.Errorf("Durable/TTL = %v/%d, want true/0 (server applies order_ttl_seconds)", env.Durable, env.TTL)
			}
			var p OrderPayload
			json.Unmarshal(env.Payload, &p)
			if p.Status != tc.status {
				t.Errorf("Status = %q, want %q", p.Status, tc.status)
			}
			if p.FilledQty != tc.wantFilled {
				t.Errorf("FilledQty = %v, want %v", p.FilledQty, tc.wantFilled)
			}
			if p.LeavesQty != tc.wantLeaves {
				t.Errorf("LeavesQty = %v, want %v", p.LeavesQty, tc.wantLeaves)
			}
			if p.OrigQty != orig.Qty {
				t.Errorf("OrigQty = %v, want %v (preserved)", p.OrigQty, orig.Qty)
			}
		})
	}
}

func TestBuildUpdateSetsAvgPriceWhenPositive(t *testing.T) {
	m, _ := testOrderManager()
	orig := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 10, Price: 100}
	env := m.buildUpdate("order.aster.r1.BTC-USDT", orig, "filled", 10, 101.5)
	var p OrderPayload
	json.Unmarshal(env.Payload, &p)
	if p.Price != 101.5 {
		t.Errorf("Price = %v, want 101.5 (avg fill price)", p.Price)
	}
}

func TestBuildRelayingAndException(t *testing.T) {
	m, _ := testOrderManager()
	orig := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 10}

	relaying := m.buildRelaying("order.aster.r1.BTC-USDT", orig, map[string]any{"action": "place", "cloid": "c1"})
	if relaying.Topic != "order.aster.r1.BTC-USDT.relaying" {
		t.Errorf("relaying.Topic = %q", relaying.Topic)
	}
	var rp OrderPayload
	json.Unmarshal(relaying.Payload, &rp)
	if rp.Status != "relaying" || rp.Meta["cloid"] != "c1" {
		t.Errorf("relaying payload = %+v", rp)
	}

	exc := m.buildException("order.aster.r1.BTC-USDT", orig, excMeta("cancel", "boom"))
	if exc.Topic != "order.aster.r1.BTC-USDT.exception" {
		t.Errorf("exception.Topic = %q", exc.Topic)
	}
	var ep OrderPayload
	json.Unmarshal(exc.Payload, &ep)
	if ep.Status != "exception" || ep.Meta["message"] != "boom" || ep.Meta["source"] != "aster" {
		t.Errorf("exception payload = %+v", ep)
	}
}

func TestProcessOrderTradeUpdateStatusMapping(t *testing.T) {
	cases := []struct {
		asterStatus string
		wantSuffix  string // "" means no envelope should be published
	}{
		{"NEW", ""},
		{"PARTIALLY_FILLED", "filled"}, // "partial" maps to the .filled suffix
		{"FILLED", "filled"},
		{"CANCELED", "cancelled"},
		{"EXPIRED", "cancelled"},
		{"REJECTED", ""},
		{"NEW_INSURANCE", ""},
		{"NEW_ADL", ""},
	}
	for _, tc := range cases {
		t.Run(tc.asterStatus, func(t *testing.T) {
			m, sendCh := testOrderManager()
			ao := &activeOrder{
				baseTopic: "order.aster.r1.BTC-USDT",
				orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 10},
				cloid:     "c1",
			}
			m.oidMap.Store(int64(555), ao)
			m.quantbookMap.Store("o1", int64(555))
			m.cloidMap.Store("c1", ao)

			m.processOrderTradeUpdate(t.Context(), asterOrderTradeUpdate{
				Symbol: "BTCUSDT", ClientOrderID: "c1", OrderID: 555,
				OrderStatus: tc.asterStatus, FilledQty: "4", AvgPrice: "101.5",
			})

			select {
			case env := <-sendCh:
				if tc.wantSuffix == "" {
					t.Fatalf("unexpected envelope published for status %s: topic=%s", tc.asterStatus, env.Topic)
				}
				wantTopic := "order.aster.r1.BTC-USDT." + tc.wantSuffix
				if env.Topic != wantTopic {
					t.Errorf("Topic = %q, want %q", env.Topic, wantTopic)
				}
			default:
				if tc.wantSuffix != "" {
					t.Fatalf("expected an envelope for status %s, got none", tc.asterStatus)
				}
			}
		})
	}
}

func TestProcessOrderTradeUpdateAccumulatesFee(t *testing.T) {
	m, sendCh := testOrderManager()
	feeCh := make(chan feeDelta, 4)
	m.feeCh = feeCh
	ao := &activeOrder{
		baseTopic: "order.aster.r1.BTC-USDT",
		orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 10},
		cloid:     "c1",
	}
	m.oidMap.Store(int64(555), ao)
	m.quantbookMap.Store("o1", int64(555))
	m.cloidMap.Store("c1", ao)

	m.processOrderTradeUpdate(t.Context(), asterOrderTradeUpdate{
		Symbol: "BTCUSDT", ClientOrderID: "c1", OrderID: 555,
		OrderStatus: "PARTIALLY_FILLED", ExecutionType: "TRADE", FilledQty: "4", AvgPrice: "101.5",
		Commission: "0.4", CommissionAsset: "USDT",
	})
	<-sendCh // partial
	select {
	case fd := <-feeCh:
		if fd.symbol != "BTC-USDT" || fd.delta != 0.4 {
			t.Fatalf("feeDelta after first trade = %+v, want {BTC-USDT 0.4}", fd)
		}
	default:
		t.Fatal("expected a feeDelta on feeCh after first trade")
	}

	m.processOrderTradeUpdate(t.Context(), asterOrderTradeUpdate{
		Symbol: "BTCUSDT", ClientOrderID: "c1", OrderID: 555,
		OrderStatus: "FILLED", ExecutionType: "TRADE", FilledQty: "10", AvgPrice: "101.5",
		Commission: "0.6", CommissionAsset: "USDT",
	})
	env := <-sendCh // filled
	select {
	case fd := <-feeCh:
		if fd.symbol != "BTC-USDT" || fd.delta != 0.6 {
			t.Fatalf("feeDelta after second trade = %+v, want {BTC-USDT 0.6}", fd)
		}
	default:
		t.Fatal("expected a feeDelta on feeCh after second trade")
	}

	var p OrderPayload
	json.Unmarshal(env.Payload, &p)
	if p.Fee != 1.0 {
		t.Errorf("Fee = %v, want 1.0 (0.4 + 0.6 accumulated)", p.Fee)
	}
	if p.FeeAsset != "USDT" {
		t.Errorf("FeeAsset = %q, want %q", p.FeeAsset, "USDT")
	}
}

// TestProcessOrderTradeUpdateNilFeeChDoesNotBlock guards against a nil feeCh
// (as testOrderManager()'s other callers leave it, and orders_handle_test.go
// passes explicitly) hanging processOrderTradeUpdate — sending on a nil
// channel blocks forever, so the nil check is load-bearing, not defensive
// dead code.
func TestProcessOrderTradeUpdateNilFeeChDoesNotBlock(t *testing.T) {
	m, sendCh := testOrderManager()
	ao := &activeOrder{
		baseTopic: "order.aster.r1.BTC-USDT",
		orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 10},
		cloid:     "c1",
	}
	m.oidMap.Store(int64(555), ao)
	m.quantbookMap.Store("o1", int64(555))
	m.cloidMap.Store("c1", ao)

	done := make(chan struct{})
	go func() {
		m.processOrderTradeUpdate(t.Context(), asterOrderTradeUpdate{
			Symbol: "BTCUSDT", ClientOrderID: "c1", OrderID: 555,
			OrderStatus: "PARTIALLY_FILLED", ExecutionType: "TRADE", FilledQty: "4", AvgPrice: "101.5",
			Commission: "0.4", CommissionAsset: "USDT",
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("processOrderTradeUpdate should not block when feeCh is nil")
	}
	<-sendCh // drain the partial envelope
}

func TestProcessOrderTradeUpdateFilledClearsTracking(t *testing.T) {
	m, _ := testOrderManager()
	ao := &activeOrder{
		baseTopic: "order.aster.r1.BTC-USDT",
		orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 10},
		cloid:     "c1",
	}
	m.oidMap.Store(int64(555), ao)
	m.quantbookMap.Store("o1", int64(555))
	m.cloidMap.Store("c1", ao)

	m.processOrderTradeUpdate(t.Context(), asterOrderTradeUpdate{
		Symbol: "BTCUSDT", ClientOrderID: "c1", OrderID: 555,
		OrderStatus: "FILLED", FilledQty: "10", AvgPrice: "100",
	})

	if _, ok := m.oidMap.Load(int64(555)); ok {
		t.Error("oidMap should be cleared after FILLED")
	}
	if _, ok := m.quantbookMap.Load("o1"); ok {
		t.Error("quantbookMap should be cleared after FILLED")
	}
	if _, ok := m.cloidMap.Load("c1"); ok {
		t.Error("cloidMap should be cleared after FILLED")
	}
}

func TestProcessOrderTradeUpdateFallsBackToCloidMap(t *testing.T) {
	m, sendCh := testOrderManager()
	ao := &activeOrder{
		baseTopic: "order.aster.r1.BTC-USDT",
		orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 10},
		cloid:     "c1",
	}
	// Simulate the race: cloidMap is populated (pre-registered before the
	// REST call) but oidMap is NOT yet populated (placeOrder hasn't returned).
	m.cloidMap.Store("c1", ao)

	m.processOrderTradeUpdate(t.Context(), asterOrderTradeUpdate{
		Symbol: "BTCUSDT", ClientOrderID: "c1", OrderID: 555,
		OrderStatus: "PARTIALLY_FILLED", FilledQty: "3", AvgPrice: "100",
	})

	select {
	case env := <-sendCh:
		if env.Topic != "order.aster.r1.BTC-USDT.filled" {
			t.Errorf("Topic = %q", env.Topic)
		}
	default:
		t.Fatal("expected an envelope via cloidMap fallback")
	}
	if _, ok := m.oidMap.Load(int64(555)); !ok {
		t.Error("oidMap should be fast-path populated after cloidMap fallback")
	}
}

func TestProcessOrderTradeUpdateIgnoresUnknownOrder(t *testing.T) {
	m, sendCh := testOrderManager()
	m.processOrderTradeUpdate(t.Context(), asterOrderTradeUpdate{
		Symbol: "BTCUSDT", ClientOrderID: "unknown-cloid", OrderID: 999,
		OrderStatus: "FILLED", FilledQty: "1",
	})
	select {
	case env := <-sendCh:
		t.Fatalf("unexpected envelope for untracked order: %+v", env)
	default:
	}
}

func TestLookupSymbol(t *testing.T) {
	m, _ := testOrderManager()
	asterSymbol, sp, ok := m.lookupSymbol("BTC-USDT")
	if !ok || asterSymbol != "BTCUSDT" || sp.PricePrecision != 1 || sp.QuantityPrecision != 3 {
		t.Errorf("lookupSymbol(BTC-USDT) = %q, %+v, %v", asterSymbol, sp, ok)
	}
	if _, _, ok := m.lookupSymbol("ETH-USDT"); ok {
		t.Error("lookupSymbol(ETH-USDT) should not be found")
	}
}

func TestFormatPriceAndQty(t *testing.T) {
	sp := SymbolPrecision{PricePrecision: 1, QuantityPrecision: 3}
	if got := formatPrice(63359.856, sp); got != "63359.9" {
		t.Errorf("formatPrice() = %q, want %q", got, "63359.9")
	}
	if got := formatQty(0.0105, sp); got != "0.011" {
		t.Errorf("formatQty() = %q, want %q", got, "0.011")
	}
}
