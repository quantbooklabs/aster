package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeAsterServer returns an httptest server whose /fapi/v3/order handler
// replies according to method, letting each test configure the responses it
// needs without asserting on the (already-covered-elsewhere) signing details.
func fakeAsterServer(t *testing.T, onOrder func(w http.ResponseWriter, r *http.Request)) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/fapi/v3/order", onOrder)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func testOrderManagerAgainst(t *testing.T, srvURL string) (*orderManager, chan *Envelope) {
	t.Helper()
	cfg := &Config{
		Venue: "aster", Name: "aster", AsterRestURL: srvURL,
		EIP712Domain: EIP712Domain{Name: "AsterSignTransaction", Version: "1", ChainID: 714, VerifyingContract: "0x0000000000000000000000000000000000000000"},
	}
	acct := AccountConfig{UserAddress: "0xUSER", SignerAddress: "0xSIGNER", PrivateKeyHex: "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"}
	exchange, err := newExchangeClient(cfg, acct)
	if err != nil {
		t.Fatalf("newExchangeClient: %v", err)
	}
	sendCh := make(chan *Envelope, 16)
	m := newOrderManager(cfg, "a1", exchange, map[string]SymbolPrecision{
		"BTC-USDT": {PricePrecision: 1, QuantityPrecision: 3},
	}, nil, sendCh)
	m.symbols = map[string]string{"BTC-USDT": "BTCUSDT"}
	return m, sendCh
}

func orderEnvelope(topic string, p OrderPayload) *Envelope {
	payload, _ := json.Marshal(p)
	return &Envelope{Type: TypeOrder, Topic: topic, Payload: payload}
}

func drainTopics(t *testing.T, ch chan *Envelope, n int) []string {
	t.Helper()
	var topics []string
	for i := 0; i < n; i++ {
		select {
		case env := <-ch:
			topics = append(topics, env.Topic)
		default:
			t.Fatalf("expected %d envelopes, got %d: %v", n, i, topics)
		}
	}
	select {
	case env := <-ch:
		t.Fatalf("unexpected extra envelope: %s", env.Topic)
	default:
	}
	return topics
}

func TestHandlePlaceLimitOrder(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "NEW"})
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)

	env := orderEnvelope("order.aster.r1.BTC-USDT", OrderPayload{
		OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 1, Price: 63000, Status: "new",
	})
	m.handle(t.Context(), env)

	topics := drainTopics(t, sendCh, 2)
	if topics[0] != "order.aster.r1.BTC-USDT.relaying" || topics[1] != "order.aster.r1.BTC-USDT.open" {
		t.Errorf("topics = %v, want [relaying open]", topics)
	}
	if v, ok := m.quantbookMap.Load("o1"); !ok || v.(int64) != 42 {
		t.Errorf("quantbookMap[o1] = %v, %v, want 42, true", v, ok)
	}
}

func TestHandlePlaceMarketOrderDoesNotPublishOpen(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 43, Status: "NEW"})
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)

	env := orderEnvelope("order.aster.r1.BTC-USDT", OrderPayload{
		OrderID: "o2", Symbol: "BTC-USDT", Side: "sell", Qty: 1, Price: 0, Status: "new",
	})
	m.handle(t.Context(), env)

	// Only "relaying" — market orders wait for the WS fill/expiry, no "open".
	topics := drainTopics(t, sendCh, 1)
	if topics[0] != "order.aster.r1.BTC-USDT.relaying" {
		t.Errorf("topics = %v, want [relaying]", topics)
	}
	if av, ok := m.oidMap.Load(int64(43)); !ok || !av.(*activeOrder).isMarket {
		t.Error("oidMap[43] should be tracked as a market order")
	}
}

func TestHandlePlaceQtyRoundsToZeroIsRejectedLocally(t *testing.T) {
	called := false
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 99, Status: "NEW"})
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)

	// BTC-USDT has QuantityPrecision 3 (min lot 0.001) — 0.0004 truncates to
	// "0.000" and must be rejected before ever reaching the exchange.
	env := orderEnvelope("order.aster.r1.BTC-USDT", OrderPayload{
		OrderID: "o9", Symbol: "BTC-USDT", Side: "sell", Qty: 0.0004, Price: 63000, Status: "new",
	})
	m.handle(t.Context(), env)

	if called {
		t.Error("exchange should not have been called for a sub-precision qty")
	}
	topics := drainTopics(t, sendCh, 1)
	if topics[0] != "order.aster.r1.BTC-USDT.exception" {
		t.Errorf("topics = %v, want [exception]", topics)
	}
	if _, ok := m.quantbookMap.Load("o9"); ok {
		t.Error("quantbookMap should not track a rejected order")
	}
}

func TestHandlePlaceImmediateFill(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 44, Status: "FILLED", AvgPrice: "63005.5"})
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)

	env := orderEnvelope("order.aster.r1.BTC-USDT", OrderPayload{
		OrderID: "o3", Symbol: "BTC-USDT", Side: "buy", Qty: 1, Price: 0, Status: "new",
	})
	m.handle(t.Context(), env)

	topics := drainTopics(t, sendCh, 2)
	if topics[0] != "order.aster.r1.BTC-USDT.relaying" || topics[1] != "order.aster.r1.BTC-USDT.filled" {
		t.Errorf("topics = %v, want [relaying filled]", topics)
	}
	if _, ok := m.oidMap.Load(int64(44)); ok {
		t.Error("oidMap should be cleared after immediate fill")
	}
}

func TestHandleCancelKnownOrder(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("method = %s, want DELETE", r.Method)
		}
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "CANCELED"})
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)
	ao := &activeOrder{baseTopic: "order.aster.r1.BTC-USDT", orig: OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 1}, cloid: "c1"}
	m.quantbookMap.Store("o1", int64(42))
	m.oidMap.Store(int64(42), ao)
	m.cloidMap.Store("c1", ao)

	env := orderEnvelope("order.aster.r1.BTC-USDT.cancel", OrderPayload{OrderID: "o1", Symbol: "BTC-USDT"})
	m.handle(t.Context(), env)

	topics := drainTopics(t, sendCh, 2)
	if topics[0] != "order.aster.r1.BTC-USDT.relaying" || topics[1] != "order.aster.r1.BTC-USDT.cancelled" {
		t.Errorf("topics = %v, want [relaying cancelled]", topics)
	}
	if _, ok := m.quantbookMap.Load("o1"); ok {
		t.Error("quantbookMap should be cleared after cancel")
	}
}

func TestHandleCancelUnknownOrder(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("REST should not be called for an untracked order")
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)

	env := orderEnvelope("order.aster.r1.BTC-USDT.cancel", OrderPayload{OrderID: "unknown", Symbol: "BTC-USDT"})
	m.handle(t.Context(), env)

	topics := drainTopics(t, sendCh, 1)
	if topics[0] != "order.aster.r1.BTC-USDT.exception" {
		t.Errorf("topics = %v, want [exception]", topics)
	}
}

func TestHandleExpiryTopicActsLikeCancel(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "CANCELED"})
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)
	ao := &activeOrder{baseTopic: "order.aster.r1.BTC-USDT", orig: OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 1}, cloid: "c1"}
	m.quantbookMap.Store("o1", int64(42))
	m.oidMap.Store(int64(42), ao)
	m.cloidMap.Store("c1", ao)

	env := orderEnvelope("expiry.aster.r1.BTC-USDT", OrderPayload{OrderID: "o1", Symbol: "BTC-USDT"})
	m.handle(t.Context(), env)

	topics := drainTopics(t, sendCh, 2)
	if topics[0] != "order.aster.r1.BTC-USDT.relaying" || topics[1] != "order.aster.r1.BTC-USDT.cancelled" {
		t.Errorf("topics = %v, want [relaying cancelled]", topics)
	}
}

func TestHandleReprice(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodDelete:
			json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "CANCELED"})
		case http.MethodPost:
			json.NewEncoder(w).Encode(OrderResponse{OrderID: 77, Status: "NEW"})
		}
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)
	ao := &activeOrder{baseTopic: "order.aster.r1.BTC-USDT", orig: OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 1, Price: 63000}, cloid: "c1"}
	m.quantbookMap.Store("o1", int64(42))
	m.oidMap.Store(int64(42), ao)
	m.cloidMap.Store("c1", ao)

	env := orderEnvelope("order.aster.r1.BTC-USDT.reprice", OrderPayload{
		OrderID: "o1", Symbol: "BTC-USDT", Meta: map[string]any{"new_price": 63500.0},
	})
	m.handle(t.Context(), env)

	topics := drainTopics(t, sendCh, 2)
	if topics[0] != "order.aster.r1.BTC-USDT.relaying" || topics[1] != "order.aster.r1.BTC-USDT.open" {
		t.Errorf("topics = %v, want [relaying open]", topics)
	}
	if v, ok := m.quantbookMap.Load("o1"); !ok || v.(int64) != 77 {
		t.Errorf("quantbookMap[o1] = %v, %v, want 77, true (new order id after replace)", v, ok)
	}
	if av, ok := m.oidMap.Load(int64(77)); !ok || av.(*activeOrder).orig.Price != 63500.0 {
		t.Errorf("oidMap[77] price = %v, want 63500", av)
	}
}

func TestHandlePlaceForwardsReduceOnlyAndPostOnly(t *testing.T) {
	var gotBody string
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, r.ContentLength)
		r.Body.Read(body)
		gotBody = string(body)
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "NEW"})
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)

	env := orderEnvelope("order.aster.r1.BTC-USDT", OrderPayload{
		OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 1, Price: 63000, Status: "new",
		ReduceOnly: true, PostOnly: true,
	})
	m.handle(t.Context(), env)
	drainTopics(t, sendCh, 2)

	if !strings.Contains(gotBody, "reduceOnly=true") {
		t.Errorf("body %q missing reduceOnly=true", gotBody)
	}
	if !strings.Contains(gotBody, "timeInForce=GTX") {
		t.Errorf("body %q missing timeInForce=GTX (post-only), want GTX not GTC", gotBody)
	}
}

func TestHandleRepricePreservesReduceOnlyAndPostOnly(t *testing.T) {
	var gotBody string
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodDelete:
			json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "CANCELED"})
		case http.MethodPost:
			body := make([]byte, r.ContentLength)
			r.Body.Read(body)
			gotBody = string(body)
			json.NewEncoder(w).Encode(OrderResponse{OrderID: 77, Status: "NEW"})
		}
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)
	ao := &activeOrder{baseTopic: "order.aster.r1.BTC-USDT", orig: OrderPayload{
		OrderID: "o1", Symbol: "BTC-USDT", Side: "buy", Qty: 1, Price: 63000,
		ReduceOnly: true, PostOnly: true,
	}, cloid: "c1"}
	m.quantbookMap.Store("o1", int64(42))
	m.oidMap.Store(int64(42), ao)
	m.cloidMap.Store("c1", ao)

	env := orderEnvelope("order.aster.r1.BTC-USDT.reprice", OrderPayload{
		OrderID: "o1", Symbol: "BTC-USDT", Meta: map[string]any{"new_price": 63500.0},
	})
	m.handle(t.Context(), env)
	drainTopics(t, sendCh, 2)

	if !strings.Contains(gotBody, "reduceOnly=true") {
		t.Errorf("replace body %q missing reduceOnly=true (should survive from original order)", gotBody)
	}
	if !strings.Contains(gotBody, "timeInForce=GTX") {
		t.Errorf("replace body %q missing timeInForce=GTX (post-only should survive from original order)", gotBody)
	}
}

func TestHandleResizeMissingMetaPublishesException(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("REST should not be called when new_qty meta is missing")
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)

	env := orderEnvelope("order.aster.r1.BTC-USDT.resize", OrderPayload{OrderID: "o1", Symbol: "BTC-USDT"})
	m.handle(t.Context(), env)

	topics := drainTopics(t, sendCh, 1)
	if topics[0] != "order.aster.r1.BTC-USDT.exception" {
		t.Errorf("topics = %v, want [exception]", topics)
	}
}

func TestHandleSyncFilled(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "FILLED", ExecutedQty: "1", AvgPrice: "63005"})
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)
	ao := &activeOrder{baseTopic: "order.aster.r1.BTC-USDT", orig: OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 1}, cloid: "c1"}
	m.quantbookMap.Store("o1", int64(42))
	m.oidMap.Store(int64(42), ao)
	m.cloidMap.Store("c1", ao)

	env := orderEnvelope("order.aster.r1.BTC-USDT.sync", OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Meta: map[string]any{"cloid": "c1"}})
	m.handle(t.Context(), env)

	// syncOrder runs in its own goroutine — wait for the envelope with a
	// timeout rather than the buffer-draining helper (no fixed timing).
	select {
	case got := <-sendCh:
		if got.Topic != "order.aster.r1.BTC-USDT.filled" {
			t.Errorf("Topic = %q, want .filled", got.Topic)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for sync result")
	}
	if _, ok := m.quantbookMap.Load("o1"); ok {
		t.Error("quantbookMap should be cleared after sync discovers FILLED")
	}
}

// TestHandleSyncOpenReRegistersTrackingForSubsequentCancel simulates a
// service restart: tracking maps start empty (as they would after a
// restart), a sync request arrives carrying the cloid the UI remembers from
// the order's last durable "open" envelope, and AsterDex still reports the
// order as NEW. After sync, tracking must be re-registered so a subsequent
// cancel succeeds instead of failing "order not tracked".
func TestHandleSyncOpenReRegistersTrackingForSubsequentCancel(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, ClientOrderID: "c1", Status: "NEW"})
		case http.MethodDelete:
			json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "CANCELED"})
		default:
			t.Errorf("unexpected method %s", r.Method)
		}
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)
	// No pre-population of quantbookMap/oidMap/cloidMap — mirrors a fresh restart.

	env := orderEnvelope("order.aster.r1.BTC-USDT.sync", OrderPayload{
		OrderID: "o1", Symbol: "BTC-USDT", Qty: 1, Meta: map[string]any{"cloid": "c1"},
	})
	m.handle(t.Context(), env)

	select {
	case got := <-sendCh:
		if got.Topic != "order.aster.r1.BTC-USDT.open" {
			t.Fatalf("Topic = %q, want .open", got.Topic)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for sync result")
	}

	if v, ok := m.quantbookMap.Load("o1"); !ok || v.(int64) != 42 {
		t.Fatalf("quantbookMap[o1] = %v, %v, want 42, true — sync must re-register tracking", v, ok)
	}

	// Now cancel must succeed instead of "order not tracked".
	cancelEnv := orderEnvelope("order.aster.r1.BTC-USDT.cancel", OrderPayload{OrderID: "o1", Symbol: "BTC-USDT"})
	m.handle(t.Context(), cancelEnv)

	topics := drainTopics(t, sendCh, 2)
	if topics[0] != "order.aster.r1.BTC-USDT.relaying" || topics[1] != "order.aster.r1.BTC-USDT.cancelled" {
		t.Errorf("cancel topics = %v, want [relaying cancelled]", topics)
	}
}

func TestHandleIgnoresNonNewOrderStatus(t *testing.T) {
	srv := fakeAsterServer(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("REST should not be called for a non-'new' status envelope (echoed fan-out)")
	})
	m, sendCh := testOrderManagerAgainst(t, srv.URL)

	env := orderEnvelope("order.aster.r1.BTC-USDT", OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Status: "open"})
	m.handle(t.Context(), env)

	select {
	case got := <-sendCh:
		t.Fatalf("unexpected envelope: %s", got.Topic)
	default:
	}
}
