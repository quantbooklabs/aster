package main

import (
	"context"
	"encoding/json"
	"testing"
)

func asterOrderEnv(topic string, payload OrderPayload) *Envelope {
	raw, _ := json.Marshal(payload)
	return &Envelope{Type: TypeOrder, Topic: topic, Payload: raw}
}

func TestLatestOrderState_EmptyEvents(t *testing.T) {
	_, _, ok := latestOrderState(nil)
	if ok {
		t.Fatal("expected ok=false for empty events")
	}
}

func TestLatestOrderState_MalformedLastPayload(t *testing.T) {
	events := []*Envelope{{Payload: json.RawMessage(`not json`)}}
	_, _, ok := latestOrderState(events)
	if ok {
		t.Fatal("expected ok=false for malformed last payload")
	}
}

func TestLatestOrderState_ReturnsLatestPayloadAndCloidFromAnyEvent(t *testing.T) {
	events := []*Envelope{
		asterOrderEnv("order.aster.r1.BTC-USDT", OrderPayload{OrderID: "o1", Status: "relaying", Meta: map[string]any{"cloid": "cloid-123"}}),
		asterOrderEnv("order.aster.r1.BTC-USDT.open", OrderPayload{OrderID: "o1", Status: "open"}), // no meta — later event
	}
	p, cloid, ok := latestOrderState(events)
	if !ok {
		t.Fatal("expected ok=true")
	}
	if p.Status != "open" {
		t.Errorf("status = %q, want %q (payload from the LAST event)", p.Status, "open")
	}
	if cloid != "cloid-123" {
		t.Errorf("cloid = %q, want %q (found by searching every event, not just the last)", cloid, "cloid-123")
	}
}

func TestLatestOrderState_NoCloidAnywhere(t *testing.T) {
	events := []*Envelope{
		asterOrderEnv("order.aster.r1.BTC-USDT", OrderPayload{OrderID: "o1", Status: "exception", Meta: map[string]any{"message": "no adapter"}}),
	}
	p, cloid, ok := latestOrderState(events)
	if !ok || p.Status != "exception" {
		t.Fatalf("got p=%+v ok=%v, want status=exception ok=true", p, ok)
	}
	if cloid != "" {
		t.Errorf("cloid = %q, want empty (never recorded)", cloid)
	}
}

func testAsterOrderManager(t *testing.T) (*orderManager, chan *Envelope) {
	t.Helper()
	send := make(chan *Envelope, 8)
	cfg := &Config{Venue: "aster", Name: "aster"}
	return &orderManager{cfg: cfg, send: send}, send
}

func TestResolveVenueOrder_OpenViaSync_RegistersAndPublishes(t *testing.T) {
	m, send := testAsterOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 10}
	resp := &OrderResponse{OrderID: 42, ClientOrderID: "cloid-1", Status: "NEW", ExecutedQty: "0"}

	m.resolveVenueOrder(context.Background(), "order.aster.r1.BTC-USDT", p, "cloid-1", resp, "sync")

	if _, ok := m.oidMap.Load(int64(42)); !ok {
		t.Error("oidMap not re-registered for order_id 42")
	}
	if _, ok := m.quantbookMap.Load("o1"); !ok {
		t.Error("quantbookMap not re-registered for order o1")
	}
	if _, ok := m.cloidMap.Load("cloid-1"); !ok {
		t.Error("cloidMap not re-registered for cloid-1")
	}
	select {
	case env := <-send:
		if env.Topic != "order.aster.r1.BTC-USDT.open" {
			t.Errorf("topic = %q, want the .open topic", env.Topic)
		}
	default:
		t.Fatal("sync must publish a confirmation envelope for a still-open order")
	}
}

func TestResolveVenueOrder_PartiallyFilledViaSync_PublishesPartial(t *testing.T) {
	m, send := testAsterOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 10}
	resp := &OrderResponse{OrderID: 42, ClientOrderID: "cloid-1", Status: "PARTIALLY_FILLED", ExecutedQty: "4"}

	m.resolveVenueOrder(context.Background(), "order.aster.r1.BTC-USDT", p, "cloid-1", resp, "sync")

	env := <-send
	if env.Topic != "order.aster.r1.BTC-USDT.filled" {
		t.Errorf("topic = %q, want the .filled topic (partial fills share it)", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.Status != "partial" || pl.FilledQty != 4 {
		t.Errorf("payload = %+v, want status=partial filled_qty=4", pl)
	}
}

// TestResolveVenueOrder_OpenViaReconcile_RegistersSilently is the key
// regression guard for reconcileOpenOrders' startup behavior: Quantbook already
// believes the order is non-terminal (that's why it was a reconciliation
// candidate), so re-confirming it on every single restart would mint a
// redundant seq entry into the order's history forever — only "sync" (an
// explicit user action expecting a response) should publish.
func TestResolveVenueOrder_OpenViaReconcile_RegistersSilently(t *testing.T) {
	m, send := testAsterOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 10}
	resp := &OrderResponse{OrderID: 42, ClientOrderID: "cloid-1", Status: "NEW", ExecutedQty: "0"}

	m.resolveVenueOrder(context.Background(), "order.aster.r1.BTC-USDT", p, "cloid-1", resp, "reconcile")

	if _, ok := m.oidMap.Load(int64(42)); !ok {
		t.Error("oidMap not re-registered for order_id 42")
	}
	select {
	case env := <-send:
		t.Fatalf("reconcile must not publish for a still-open order, got %+v", env)
	default:
	}
}

func TestResolveVenueOrder_Filled_ResolvesTerminal(t *testing.T) {
	m, send := testAsterOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 10}
	m.oidMap.Store(int64(42), &activeOrder{orig: p, cloid: "cloid-1"})
	m.quantbookMap.Store("o1", int64(42))
	m.cloidMap.Store("cloid-1", &activeOrder{orig: p, cloid: "cloid-1"})
	resp := &OrderResponse{OrderID: 42, Status: "FILLED", ExecutedQty: "10", AvgPrice: "3000"}

	m.resolveVenueOrder(context.Background(), "order.aster.r1.BTC-USDT", p, "cloid-1", resp, "reconcile")

	if _, ok := m.oidMap.Load(int64(42)); ok {
		t.Error("oidMap entry should be removed once resolved as filled")
	}
	if _, ok := m.quantbookMap.Load("o1"); ok {
		t.Error("quantbookMap entry should be removed once resolved as filled")
	}
	env := <-send
	if env.Topic != "order.aster.r1.BTC-USDT.filled" {
		t.Errorf("topic = %q, want the .filled topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.Status != "filled" || pl.FilledQty != 10 {
		t.Errorf("payload = %+v, want status=filled filled_qty=10", pl)
	}
	if pl.Meta["source"] != "reconcile" {
		t.Errorf("meta.source = %v, want %q", pl.Meta["source"], "reconcile")
	}
}

func TestResolveVenueOrder_Cancelled_ResolvesTerminalWithRemainder(t *testing.T) {
	m, send := testAsterOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 10}
	resp := &OrderResponse{OrderID: 42, Status: "CANCELED", ExecutedQty: "4"}

	m.resolveVenueOrder(context.Background(), "order.aster.r1.BTC-USDT", p, "cloid-1", resp, "reconcile")

	env := <-send
	if env.Topic != "order.aster.r1.BTC-USDT.cancelled" {
		t.Errorf("topic = %q, want the .cancelled topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.LeavesQty != 6 {
		t.Errorf("leaves_qty = %v, want 6 (10 orig - 4 executed)", pl.LeavesQty)
	}
	if pl.Meta["source"] != "reconcile" {
		t.Errorf("meta.source = %v, want %q", pl.Meta["source"], "reconcile")
	}
}

func TestResolveVenueOrder_UnhandledStatus_PublishesException(t *testing.T) {
	m, send := testAsterOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDT", Qty: 10}
	resp := &OrderResponse{OrderID: 42, Status: "REJECTED"}

	m.resolveVenueOrder(context.Background(), "order.aster.r1.BTC-USDT", p, "cloid-1", resp, "reconcile")

	env := <-send
	if env.Topic != "order.aster.r1.BTC-USDT.exception" {
		t.Errorf("topic = %q, want the .exception topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.Meta["action"] != "reconcile" {
		t.Errorf("meta.action = %v, want %q", pl.Meta["action"], "reconcile")
	}
	if pl.Meta["source"] != "aster" {
		t.Errorf("meta.source = %v, want %q (venue identifier, unrelated to trigger)", pl.Meta["source"], "aster")
	}
}
