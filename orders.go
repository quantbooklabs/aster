package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/xid"
)

// activeOrder holds everything needed to publish fill/cancel events for one
// in-flight order. Stored in oidMap keyed by AsterDex's orderId and in
// cloidMap keyed by the client order ID (pre-registered before the REST call
// to survive the race where a WS fill arrives before placeOrder returns).
type activeOrder struct {
	baseTopic string
	orig      OrderPayload
	cloid     string
	isMarket  bool // MARKET orders don't publish "open" — they fill or expire immediately
}

// orderManager routes incoming Quantbook order envelopes to AsterDex and fans
// user-data-stream updates back to the Quantbook server.
type orderManager struct {
	cfg       *Config
	accountID string
	exchange  *exchangeClient
	precision map[string]SymbolPrecision // Quantbook symbol → rounding rules
	symbols   map[string]string          // Quantbook symbol → aster wire symbol
	feeCh     chan<- feeDelta            // real-fee deltas fanned to this account's runPositionPublisher; nil-safe
	send      chan<- *Envelope

	quantbookMap sync.Map // Quantbook order_id (string) → aster orderId (int64)
	oidMap   sync.Map // aster orderId (int64)    → *activeOrder
	cloidMap sync.Map // clientOrderId (string)   → *activeOrder

	// positions is this account's last-known signed position per symbol
	// (positive = long, negative = short, 0 = flat). Written by
	// runPositionPublisher via a pointer to this same field (see main.go,
	// &mgr.positions) since runPositionPublisher is a free function running in
	// its own goroutine, not a method on orderManager. Read synchronously by
	// checkReduceOnly before a reduce_only order is ever relayed to the exchange.
	positions sync.Map
}

func newOrderManager(cfg *Config, accountID string, exchange *exchangeClient, precision map[string]SymbolPrecision, feeCh chan<- feeDelta, send chan<- *Envelope) *orderManager {
	symbols := make(map[string]string, len(cfg.Symbols))
	for _, s := range cfg.Symbols {
		symbols[s.Symbol] = s.AsterSymbol
	}
	return &orderManager{cfg: cfg, accountID: accountID, exchange: exchange, precision: precision, symbols: symbols, feeCh: feeCh, send: send}
}

// run reads from orders until ctx is cancelled.
func (m *orderManager) run(ctx context.Context, orders <-chan *Envelope) {
	for {
		select {
		case <-ctx.Done():
			return
		case env, ok := <-orders:
			if !ok {
				return
			}
			m.handle(ctx, env)
		}
	}
}

func (m *orderManager) handle(ctx context.Context, env *Envelope) {
	var p OrderPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		return
	}
	if p.AccountID == "" {
		p.AccountID = m.accountID
	}

	// Sync request: query AsterDex for current order status and publish result.
	if strings.HasSuffix(env.Topic, ".sync") {
		baseTopic := strings.TrimSuffix(env.Topic, ".sync")
		cloid, _ := p.Meta["cloid"].(string)
		go m.syncOrder(ctx, baseTopic, p, cloid)
		return
	}

	// Cancel request, or a TTL-expiry notification fired by the hub on the
	// separate "expiry.<venue>.<route>.<symbol>" namespace (kept apart from
	// "order.<venue>.<route>.<symbol>" so only venue adapters — not UI
	// clients already subscribed to the order topic — ever receive it) —
	// both resolve to the same "cancel this order on the exchange" action.
	if strings.HasSuffix(env.Topic, ".cancel") || strings.HasPrefix(env.Topic, "expiry.") {
		action, requestedBy := "cancel", "user"
		baseTopic := strings.TrimSuffix(env.Topic, ".cancel")
		if strings.HasPrefix(env.Topic, "expiry.") {
			action, requestedBy = "expiry", "ttl"
			baseTopic = "order." + strings.TrimPrefix(env.Topic, "expiry.")
		}
		m.doCancel(ctx, baseTopic, p, action, requestedBy)
		return
	}

	// Reprice/resize: AsterDex Futures V3 exposes a "Modify Order" endpoint,
	// but its exact request/response contract couldn't be verified against a
	// working example (see TASKS.md phase 5) — cancel-then-replace reuses the
	// already-verified place/cancel primitives instead, at the cost of a new
	// order id, the same trade-off cmd/hyperliquid makes for reprice/resize.
	if strings.HasSuffix(env.Topic, ".reprice") {
		baseTopic := strings.TrimSuffix(env.Topic, ".reprice")
		newPrice, ok := p.Meta["new_price"].(float64)
		if !ok || newPrice <= 0 {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, excMeta("reprice", "missing or invalid new_price in meta")))
			return
		}
		m.doReplace(ctx, baseTopic, p, "reprice", newPrice, 0)
		return
	}
	if strings.HasSuffix(env.Topic, ".resize") {
		baseTopic := strings.TrimSuffix(env.Topic, ".resize")
		newQty, ok := p.Meta["new_qty"].(float64)
		if !ok || newQty <= 0 {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, excMeta("resize", "missing or invalid new_qty in meta")))
			return
		}
		m.doReplace(ctx, baseTopic, p, "resize", 0, newQty)
		return
	}

	// Ignore anything that isn't a fresh "new" order (e.g. our own echoed fan-outs).
	if p.Status != "new" {
		return
	}
	m.doPlace(ctx, env.Topic, p)
}

// doPlace submits a brand-new order. price<=0 is treated as a request for a
// native AsterDex MARKET order (unlike cmd/hyperliquid/cmd/lighter, AsterDex
// exposes a real market-order type, so no IOC/slippage synthesis is needed).
func (m *orderManager) doPlace(ctx context.Context, topic string, p OrderPayload) {
	if msg := m.checkReduceOnly(p); msg != "" {
		sendOrderEnv(ctx, m.send, m.buildException(topic, p, excMeta("place", msg)))
		return
	}

	asterSymbol, sp, ok := m.lookupSymbol(p.Symbol)
	if !ok {
		log.Printf("aster: unknown symbol %q", p.Symbol)
		sendOrderEnv(ctx, m.send, m.buildException(topic, p, excMeta("place", "unknown symbol: "+p.Symbol)))
		return
	}

	// formatQty truncates to the symbol's declared decimal precision, which
	// for low-precision symbols (e.g. 3 decimals on BTC-USDT) silently
	// collapses a nonzero-but-sub-lot quantity to "0.000" — AsterDex then
	// rejects that with the cryptic "Quantity less than zero" (-4003).
	// Catch it here with a clear local message instead of round-tripping.
	qtyStr := formatQty(p.Qty, sp)
	if v, _ := strconv.ParseFloat(qtyStr, 64); v <= 0 {
		log.Printf("aster: order %s qty=%g rounds to zero at %s's %d-decimal precision", p.OrderID, p.Qty, p.Symbol, sp.QuantityPrecision)
		sendOrderEnv(ctx, m.send, m.buildException(topic, p, excMeta("place", fmt.Sprintf("qty %g rounds to zero at this symbol's precision (%d decimals) — below the minimum tradable size", p.Qty, sp.QuantityPrecision))))
		return
	}

	// Pre-register by cloid BEFORE the REST call. If the order fills
	// immediately, the WS ORDER_TRADE_UPDATE can arrive while placeOrder is
	// still blocked waiting for the HTTP response. Without this, the fill
	// event would be silently dropped and the order would stay "new".
	cloid := xid.New().String()
	isMarket := p.Price <= 0
	ao := &activeOrder{baseTopic: topic, orig: p, cloid: cloid, isMarket: isMarket}
	m.cloidMap.Store(cloid, ao)

	sendOrderEnv(ctx, m.send, m.buildRelaying(topic, p, map[string]any{
		"action": "place",
		"cloid":  cloid,
	}))

	side := strings.ToUpper(p.Side)
	orderType, priceStr, tif := "MARKET", "", ""
	if !isMarket {
		orderType, priceStr, tif = "LIMIT", formatPrice(p.Price, sp), "GTC"
		if p.PostOnly {
			tif = "GTX" // Binance-family post-only: reject rather than cross the book
		}
	}

	resp, err := m.exchange.placeOrder(ctx, asterSymbol, side, orderType, qtyStr, priceStr, tif, cloid, p.ReduceOnly)
	if err != nil {
		m.cloidMap.Delete(cloid)
		log.Printf("aster: place order %s: %v", p.OrderID, err)
		sendOrderEnv(ctx, m.send, m.buildException(topic, p, excMeta("place", err.Error())))
		return
	}
	log.Printf("aster: placed order=%s aster_order_id=%d status=%s", p.OrderID, resp.OrderID, resp.Status)

	m.quantbookMap.Store(p.OrderID, resp.OrderID)
	m.oidMap.Store(resp.OrderID, ao)

	switch resp.Status {
	case "FILLED":
		// Immediately-filled order. LoadAndDelete on cloidMap is the sole
		// arbiter of "have I already published this fill": if a racing WS
		// ORDER_TRADE_UPDATE beat this REST response, it already found the
		// order via cloidMap and cleared it — skip republishing here.
		m.oidMap.Delete(resp.OrderID)
		m.quantbookMap.Delete(p.OrderID)
		if _, wasPresent := m.cloidMap.LoadAndDelete(cloid); wasPresent {
			avgPx, _ := strconv.ParseFloat(resp.AvgPrice, 64)
			sendOrderEnv(ctx, m.send, m.buildUpdate(topic, p, "filled", p.Qty, avgPx))
		}
	case "CANCELED", "EXPIRED", "REJECTED":
		// Typically only reachable for MARKET/IOC-style orders that found no
		// liquidity — nothing was ever resting, so report as an exception
		// rather than a misleading "cancelled".
		m.clearTrackingByOrderID(resp.OrderID, ao)
		sendOrderEnv(ctx, m.send, m.buildException(topic, p, excMeta("place", "order "+resp.Status+" with no fill")))
	default: // NEW, PARTIALLY_FILLED
		if isMarket {
			// Market orders don't publish "open" — wait for the WS fill/expiry.
			return
		}
		if _, ok := m.cloidMap.Load(cloid); !ok {
			// A WS fill beat the REST response — don't overwrite "filled" with "open".
			m.oidMap.Delete(resp.OrderID)
			m.quantbookMap.Delete(p.OrderID)
			return
		}
		sendOrderEnv(ctx, m.send, m.buildUpdate(topic, p, "open", p.Qty, 0, map[string]any{"cloid": cloid}))
	}
}

// doCancel cancels an existing order. action/requestedBy distinguish a
// user-initiated cancel from a hub-fired TTL expiry.
func (m *orderManager) doCancel(ctx context.Context, baseTopic string, p OrderPayload, action, requestedBy string) {
	v, ok := m.quantbookMap.Load(p.OrderID)
	if !ok {
		log.Printf("aster: %s for unknown order %s", action, p.OrderID)
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, excMeta(action, "order not tracked — may have filled or service restarted")))
		return
	}
	orderID := v.(int64)
	asterSymbol, _, ok := m.lookupSymbol(p.Symbol)
	if !ok {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, excMeta(action, "unknown symbol: "+p.Symbol)))
		return
	}

	// Signal intent before the REST call so a restart between here and
	// confirmation lands on a recoverable state.
	av, ok := m.oidMap.Load(orderID)
	if ok {
		sendOrderEnv(ctx, m.send, m.buildRelaying(baseTopic, av.(*activeOrder).orig, map[string]any{
			"action":       action,
			"venue_oid":    orderID,
			"requested_by": requestedBy,
		}))
	}

	if _, err := m.exchange.cancelOrder(ctx, orderRef{Symbol: asterSymbol, OrderID: orderID}); err != nil {
		log.Printf("aster: %s order %s (order_id=%d): %v", action, p.OrderID, orderID, err)
		if ok {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, av.(*activeOrder).orig, map[string]any{
				"action": action, "message": err.Error(), "venue_oid": orderID, "source": "aster",
			}))
		}
		return
	}
	log.Printf("aster: %s sent order=%s order_id=%d", action, p.OrderID, orderID)
	// Publish cancelled immediately on REST success so a WS reconnect
	// between here and the ORDER_TRADE_UPDATE event doesn't leave the order open.
	if ok {
		ao := av.(*activeOrder)
		m.clearTrackingByOrderID(orderID, ao)
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, ao.orig, "cancelled", ao.orig.Qty, 0))
	}
}

// doReplace implements reprice/resize as cancel-then-place (see the comment
// in handle()). newPrice/newQty of 0 means "keep the existing value".
func (m *orderManager) doReplace(ctx context.Context, baseTopic string, p OrderPayload, action string, newPrice, newQty float64) {
	v, ok := m.quantbookMap.Load(p.OrderID)
	if !ok {
		log.Printf("aster: %s for unknown order %s", action, p.OrderID)
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, excMeta(action, "order not tracked — may have filled or service restarted")))
		return
	}
	orderID := v.(int64)
	asterSymbol, sp, ok := m.lookupSymbol(p.Symbol)
	if !ok {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, excMeta(action, "unknown symbol: "+p.Symbol)))
		return
	}
	av, ok := m.oidMap.Load(orderID)
	if !ok {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, excMeta(action, "active order not found — may have filled")))
		return
	}
	ao := av.(*activeOrder)

	sendOrderEnv(ctx, m.send, m.buildRelaying(baseTopic, ao.orig, map[string]any{
		"action": action, "venue_oid": orderID,
	}))

	price, qty := ao.orig.Price, ao.orig.Qty
	if newPrice > 0 {
		price = newPrice
	}
	if newQty > 0 {
		qty = newQty
	}

	// See the identical guard in doPlace: formatQty truncates to the symbol's
	// decimal precision, which can silently collapse a valid nonzero qty to
	// "0.000". Check before the cancel leg fires so a bad resize doesn't
	// leave the order cancelled with nothing to replace it.
	qtyStr := formatQty(qty, sp)
	if v, _ := strconv.ParseFloat(qtyStr, 64); v <= 0 {
		log.Printf("aster: %s order %s qty=%g rounds to zero at %s's %d-decimal precision", action, p.OrderID, qty, p.Symbol, sp.QuantityPrecision)
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, excMeta(action, fmt.Sprintf("qty %g rounds to zero at this symbol's precision (%d decimals) — below the minimum tradable size", qty, sp.QuantityPrecision))))
		return
	}

	// Evict before the cancel REST call so a WS cancel event arriving
	// in-flight for the old order id is dropped by processOrderTradeUpdate
	// rather than published as a spurious "cancelled". Restored on failure.
	m.oidMap.Delete(orderID)
	m.cloidMap.Delete(ao.cloid)

	if _, err := m.exchange.cancelOrder(ctx, orderRef{Symbol: asterSymbol, OrderID: orderID}); err != nil {
		m.oidMap.Store(orderID, ao)
		m.cloidMap.Store(ao.cloid, ao)
		log.Printf("aster: %s cancel leg for order %s (order_id=%d): %v", action, p.OrderID, orderID, err)
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
			"action": action, "message": err.Error(), "venue_oid": orderID, "source": "aster",
		}))
		return
	}

	newCloid := xid.New().String()
	newAo := &activeOrder{baseTopic: baseTopic, orig: ao.orig, cloid: newCloid}
	newAo.orig.Price = price
	newAo.orig.Qty = qty
	m.cloidMap.Store(newCloid, newAo)

	// Aster's "reprice" is cancel-and-replace, not a true in-place amend, so
	// reduce-only/post-only must be re-specified from the order's original
	// values here or they'd silently reset on every reprice/resize.
	tif := "GTC"
	if ao.orig.PostOnly {
		tif = "GTX"
	}
	resp, err := m.exchange.placeOrder(ctx, asterSymbol, strings.ToUpper(ao.orig.Side), "LIMIT", qtyStr, formatPrice(price, sp), tif, newCloid, ao.orig.ReduceOnly)
	if err != nil {
		m.cloidMap.Delete(newCloid)
		// The cancel leg already succeeded — the old order is genuinely gone
		// from the exchange, so report "cancelled" (ground truth) rather than
		// "exception" (which implies the last confirmed status is unchanged).
		log.Printf("aster: %s order %s (order_id=%d): cancel succeeded but replace failed — order is now flat: %v", action, p.OrderID, orderID, err)
		m.quantbookMap.Delete(p.OrderID)
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, ao.orig, "cancelled", ao.orig.Qty, 0, map[string]any{
			"action": action, "message": "replace failed after cancel — see server logs: " + err.Error(), "source": "aster",
		}))
		return
	}

	m.oidMap.Store(resp.OrderID, newAo)
	m.quantbookMap.Store(p.OrderID, resp.OrderID)
	log.Printf("aster: %s order=%s order_id=%d→%d price=%g qty=%g", action, p.OrderID, orderID, resp.OrderID, price, qty)

	sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, newAo.orig, "open", newAo.orig.Qty, 0, map[string]any{
		"action": action, "venue_oid": resp.OrderID,
	}))
}

// syncOrder queries AsterDex for the current order status and publishes the
// corresponding lifecycle event. Runs in its own goroutine.
func (m *orderManager) syncOrder(ctx context.Context, baseTopic string, syncPayload OrderPayload, cloid string) {
	orig := syncPayload
	orig.Status = "new"

	asterSymbol, _, ok := m.lookupSymbol(syncPayload.Symbol)
	if !ok {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, excMeta("sync", "unknown symbol: "+syncPayload.Symbol)))
		return
	}

	var ref orderRef
	ref.Symbol = asterSymbol
	if v, ok := m.quantbookMap.Load(syncPayload.OrderID); ok {
		orderID := v.(int64)
		ref.OrderID = orderID
		if av, ok := m.oidMap.Load(orderID); ok {
			orig = av.(*activeOrder).orig
		}
	} else if cloid != "" {
		ref.ClientOrderID = cloid
	} else {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, excMeta("sync", "order not tracked and no client order id available — restart may have cleared state")))
		return
	}

	log.Printf("aster: sync query order=%s ref=%+v", syncPayload.OrderID, ref)
	resp, err := m.exchange.queryOrder(ctx, ref)
	if err != nil {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, excMeta("sync", err.Error())))
		return
	}
	log.Printf("aster: sync order=%s status=%s", syncPayload.OrderID, resp.Status)
	m.resolveVenueOrder(ctx, baseTopic, orig, cloid, resp, "sync")
}

// resolveVenueOrder applies AsterDex's ground truth for one order — shared
// between the manual ".sync" request path (syncOrder: one order queried on
// demand, in direct response to a user action) and reconciliation's
// fallback path (reconcileOpenOrders, reconcile.go: called only for orders
// NOT found in the bulk openOrders snapshot, since that snapshot already
// gives a direct, query-free answer for anything still genuinely resting).
//
// trigger labels which path called this ("sync" or "reconcile"): it's
// passed straight through to excMeta as the "action" label on exceptions
// (excMeta's own "source": "aster" is an unrelated venue identifier stamped
// on every exception in this file), and stamped as "source" into successful
// terminal-update meta — new for this cycle, syncOrder's filled/cancelled
// branches previously carried no meta at all. It also gates one behavioral
// difference: on the "still open"/"still partially filled" outcome, "sync"
// always publishes a fresh confirmation back (the user clicked Sync and
// expects a response), while "reconcile" only re-registers the in-memory
// tracking maps silently — Quantbook's own state is already non-terminal for
// every order reconcileOpenOrders resolves this way, so publishing there
// too would mint a redundant seq entry into the order's history on every
// single service restart.
func (m *orderManager) resolveVenueOrder(ctx context.Context, baseTopic string, orig OrderPayload, cloid string, resp *OrderResponse, trigger string) {
	filledQty, _ := strconv.ParseFloat(resp.ExecutedQty, 64)
	avgPrice, _ := strconv.ParseFloat(resp.AvgPrice, 64)

	switch resp.Status {
	case "NEW", "PARTIALLY_FILLED":
		// Re-register tracking maps — after a restart these are empty even
		// though the order is confirmed still live on the exchange, so a
		// subsequent cancel/reprice/resize must not fail as "not tracked".
		if resp.OrderID != 0 {
			respCloid := cloid
			if resp.ClientOrderID != "" {
				respCloid = resp.ClientOrderID
			}
			ao := &activeOrder{baseTopic: baseTopic, orig: orig, cloid: respCloid}
			m.quantbookMap.Store(orig.OrderID, resp.OrderID)
			m.oidMap.Store(resp.OrderID, ao)
			if respCloid != "" {
				m.cloidMap.Store(respCloid, ao)
			}
		}
		if trigger == "sync" {
			if resp.Status == "NEW" {
				sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "open", orig.Qty, avgPrice, map[string]any{
					"cloid": cloid, "source": trigger,
				}))
			} else {
				sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "partial", filledQty, avgPrice, map[string]any{
					"cloid": cloid, "source": trigger,
				}))
			}
		}
	case "FILLED":
		m.clearTracking(orig.OrderID)
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "filled", orig.Qty, avgPrice, map[string]any{"source": trigger}))
	case "CANCELED", "EXPIRED":
		m.clearTracking(orig.OrderID)
		remaining := orig.Qty - filledQty
		if remaining < 0 {
			remaining = 0
		}
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "cancelled", remaining, 0, map[string]any{"source": trigger}))
	default: // REJECTED, or anything unexpected
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, excMeta(trigger, "unexpected status: "+resp.Status)))
	}
}

// runUserDataListener reads ORDER_TRADE_UPDATE events and publishes Quantbook
// lifecycle envelopes. Runs in its own goroutine, separate from run(), since
// it drains a different channel (the user-data WS, not inbound Quantbook orders).
func (m *orderManager) runUserDataListener(ctx context.Context, orderCh <-chan asterOrderTradeUpdate) {
	for {
		select {
		case <-ctx.Done():
			return
		case upd, ok := <-orderCh:
			if !ok {
				return
			}
			m.processOrderTradeUpdate(ctx, upd)
		}
	}
}

func (m *orderManager) processOrderTradeUpdate(ctx context.Context, upd asterOrderTradeUpdate) {
	v, ok := m.oidMap.Load(upd.OrderID)
	if !ok {
		// Race: WS arrived before placeOrder returned and populated oidMap.
		// Fall back to cloidMap, pre-registered before the REST call.
		if upd.ClientOrderID == "" {
			return
		}
		v, ok = m.cloidMap.Load(upd.ClientOrderID)
		if !ok {
			return // not our order
		}
		m.oidMap.Store(upd.OrderID, v) // fast-path future events for this order
	}
	ao := v.(*activeOrder)

	filledQty, _ := strconv.ParseFloat(upd.FilledQty, 64) // cumulative ("z")
	avgPrice, _ := strconv.ParseFloat(upd.AvgPrice, 64)

	if upd.ExecutionType == "TRADE" {
		if commission, err := strconv.ParseFloat(upd.Commission, 64); err == nil {
			ao.orig.Fee += commission
			if commission != 0 && m.feeCh != nil {
				select {
				case m.feeCh <- feeDelta{symbol: ao.orig.Symbol, delta: commission}:
				case <-ctx.Done():
				}
			}
		}
		if upd.CommissionAsset != "" {
			ao.orig.FeeAsset = upd.CommissionAsset
		}
	}

	switch upd.OrderStatus {
	case "NEW":
		// No action: already published "open" from the REST response at
		// placement time (mirrors cmd/hyperliquid's treatment of
		// orderUpdates OrderStatusOpen).

	case "PARTIALLY_FILLED":
		log.Printf("aster: partial fill order=%s order_id=%d filled=%g/%g", ao.orig.OrderID, upd.OrderID, filledQty, ao.orig.Qty)
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "partial", filledQty, avgPrice))

	case "FILLED":
		m.clearTrackingByOrderID(upd.OrderID, ao)
		log.Printf("aster: fill order=%s order_id=%d", ao.orig.OrderID, upd.OrderID)
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "filled", ao.orig.Qty, avgPrice))

	case "CANCELED", "EXPIRED":
		m.clearTrackingByOrderID(upd.OrderID, ao)
		remaining := ao.orig.Qty - filledQty
		if remaining < 0 {
			remaining = 0
		}
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "cancelled", remaining, 0))

	default:
		// REJECTED, NEW_INSURANCE, NEW_ADL — ignore. REJECTED already
		// surfaces via the REST error path at placement time.
	}
}

// lookupSymbol maps a Quantbook symbol to its AsterDex wire symbol and rounding rules.
func (m *orderManager) lookupSymbol(symbol string) (asterSymbol string, sp SymbolPrecision, ok bool) {
	asterSymbol, ok = m.symbols[symbol]
	if !ok {
		return "", SymbolPrecision{}, false
	}
	sp, ok = m.precision[symbol]
	return asterSymbol, sp, ok
}

// clearTracking removes all tracking state for a Quantbook order, looked up by
// Quantbook order_id (used by syncOrder, which doesn't have an *activeOrder in hand).
func (m *orderManager) clearTracking(quantbookOrderID string) {
	if v, ok := m.quantbookMap.LoadAndDelete(quantbookOrderID); ok {
		orderID := v.(int64)
		if av, ok := m.oidMap.LoadAndDelete(orderID); ok {
			m.cloidMap.Delete(av.(*activeOrder).cloid)
		}
	}
}

// clearTrackingByOrderID removes all tracking state for ao, already known by
// its AsterDex orderID (avoids a redundant quantbookMap lookup).
func (m *orderManager) clearTrackingByOrderID(orderID int64, ao *activeOrder) {
	m.oidMap.Delete(orderID)
	m.quantbookMap.Delete(ao.orig.OrderID)
	m.cloidMap.Delete(ao.cloid)
}

// excMeta builds the standard exception meta map.
func excMeta(action, message string) map[string]any {
	return map[string]any{"action": action, "message": message, "source": "aster"}
}

// signedQty converts a PositionPayload's side/size into a single signed
// value (positive = long, negative = short, 0 = flat) for storage in
// orderManager.positions.
func signedQty(side string, size float64) float64 {
	switch side {
	case "short":
		return -size
	case "flat":
		return 0
	default:
		return size
	}
}

// checkReduceOnly returns a rejection message if p is a reduce_only order
// this account's last-known position can't support (flat, or the wrong
// side) — "" means proceed. Best-effort: relies on the last position
// snapshot received over the WS feed, which can lag the exchange's true
// state by up to one update cycle. Deliberately fails open (returns "")
// when the symbol has no entry at all — e.g. right after connector startup,
// before the first position snapshot arrives — since rejecting a
// legitimately valid reduce_only order in that narrow window would be a
// regression; the exchange still enforces reduce_only on its own as a
// backstop either way.
func (m *orderManager) checkReduceOnly(p OrderPayload) string {
	if !p.ReduceOnly {
		return ""
	}
	v, ok := m.positions.Load(p.Symbol)
	if !ok {
		return ""
	}
	qty := v.(float64)
	switch {
	case qty == 0:
		return fmt.Sprintf("reduce_only rejected: no open position on %s to reduce", p.Symbol)
	case p.Side == "sell" && qty < 0:
		return fmt.Sprintf("reduce_only rejected: position on %s is already short, a sell would increase it", p.Symbol)
	case p.Side == "buy" && qty > 0:
		return fmt.Sprintf("reduce_only rejected: position on %s is already long, a buy would increase it", p.Symbol)
	}
	return ""
}

// buildUpdate constructs a durable order-lifecycle envelope.
// qty is the qty relevant to this event (partial cumulative amount, full
// size, or remaining size at cancel). avgPx is the average fill price (0 if
// unknown). An optional meta map may be passed as the last argument.
func (m *orderManager) buildUpdate(baseTopic string, orig OrderPayload, status string, qty, avgPx float64, meta ...map[string]any) *Envelope {
	p := orig
	p.Status = status
	p.Qty = qty
	p.OrigQty = orig.Qty
	if avgPx > 0 {
		p.Price = avgPx
	}
	if len(meta) > 0 {
		p.Meta = meta[0]
	}

	switch status {
	case "open":
		p.FilledQty = 0
		p.LeavesQty = 0
	case "partial":
		p.FilledQty = qty
		p.LeavesQty = orig.Qty - qty
	case "filled":
		p.FilledQty = orig.Qty
		p.LeavesQty = 0
	case "cancelled":
		p.FilledQty = orig.Qty - qty
		p.LeavesQty = qty
	}

	suffix := "filled"
	switch status {
	case "cancelled":
		suffix = "cancelled"
	case "open":
		suffix = "open"
	}

	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + "." + suffix,
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

// buildRelaying constructs a durable "relaying" envelope published just
// before a REST call fires. meta must contain at least "action" plus any
// venue-specific fields useful for recovery (cloid, venue_oid, …).
func (m *orderManager) buildRelaying(baseTopic string, orig OrderPayload, meta map[string]any) *Envelope {
	p := orig
	p.Status = "relaying"
	p.OrigQty = orig.Qty
	p.Meta = meta
	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + ".relaying",
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

// buildException constructs a durable "exception" envelope for transitions
// that failed (REST error, unknown order, unrecognised symbol, etc.). The
// order's last confirmed status is unchanged on the exchange; meta carries
// the reason.
func (m *orderManager) buildException(baseTopic string, orig OrderPayload, meta map[string]any) *Envelope {
	p := orig
	p.Status = "exception"
	p.OrigQty = orig.Qty
	p.Meta = meta
	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + ".exception",
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

// sendOrderEnv delivers a durable order lifecycle envelope without dropping.
// Unlike market-data sends (which drop when the channel is full — acceptable
// for ephemeral data), order events must never be lost, so this blocks until
// space is available or ctx is cancelled.
func sendOrderEnv(ctx context.Context, ch chan<- *Envelope, env *Envelope) {
	select {
	case ch <- env:
	case <-ctx.Done():
	}
}
