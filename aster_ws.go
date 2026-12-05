package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// asterReadTimeout must comfortably exceed AsterDex's server ping interval
// (~3 minutes, Binance-compatible) so a quiet stream (e.g. no subscriptions)
// isn't dropped; the ping handler in connect renews it as pings arrive.
const asterReadTimeout = 5 * time.Minute

// asterDepthLevel is one [price, quantity] pair as sent by AsterDex (both
// wire-encoded as strings).
type asterDepthLevel [2]string

// asterDepthEvent is a partial-depth ("<symbol>@depth<N>@100ms") message.
// AsterDex's partial-depth stream always carries the full top-N snapshot for
// each side (server-maintained, pre-sorted best-first) — unlike the
// differential depth stream, no local book merging is needed.
type asterDepthEvent struct {
	EventType string            `json:"e"`
	EventTime int64             `json:"E"`
	Symbol    string            `json:"s"`
	Bids      []asterDepthLevel `json:"b"`
	Asks      []asterDepthLevel `json:"a"`
}

// asterAggTradeEvent is an "<symbol>@aggTrade" message.
type asterAggTradeEvent struct {
	EventType    string `json:"e"`
	EventTime    int64  `json:"E"`
	Symbol       string `json:"s"`
	TradeID      int64  `json:"a"`
	Price        string `json:"p"`
	Qty          string `json:"q"`
	TradeTime    int64  `json:"T"`
	IsBuyerMaker bool   `json:"m"`
}

// asterMarkPriceEvent is a "<symbol>@markPrice@1s" message. Both "p" (mark
// price) and "P" (estimated settle price) must be declared explicitly —
// encoding/json's case-insensitive fallback would otherwise let one
// silently clobber the other (see aster_ws.go's dispatch doc comment for
// the same bug in a different event).
type asterMarkPriceEvent struct {
	EventType       string `json:"e"`
	EventTime       int64  `json:"E"`
	Symbol          string `json:"s"`
	MarkPrice       string `json:"p"`
	IndexPrice      string `json:"i"`
	EstSettlePrice  string `json:"P"`
	FundingRate     string `json:"r"`
	NextFundingTime int64  `json:"T"`
}

// depthSub pairs an AsterDex wire symbol (e.g. "BTCUSDT") with its output channel.
type depthSub struct {
	asterSymbol string
	ch          chan<- asterDepthEvent
}

// tradeSub pairs an AsterDex wire symbol with its aggTrade output channel.
type tradeSub struct {
	asterSymbol string
	ch          chan<- asterAggTradeEvent
}

// markPriceSub pairs an AsterDex wire symbol with its markPrice output
// channel. Unlike depthSub/tradeSub, multiple subs can share the same
// symbol — every configured account's position publisher subscribes
// independently, so dispatch fans out to all of them (see dispatch).
type markPriceSub struct {
	asterSymbol string
	ch          chan<- asterMarkPriceEvent
}

// asterWS manages the AsterDex Futures V3 market-data WebSocket connection
// with automatic reconnect. Register subscriptions before calling run; they
// are replayed on every reconnect via a single dynamic SUBSCRIBE frame.
type asterWS struct {
	cfg         *Config
	depth       int // requested partial-depth levels per side (5, 10, or 20)
	venueStatus *asterVenueStatus

	depthSubs     []depthSub
	tradeSubs     []tradeSub
	markPriceSubs []markPriceSub

	writeMu sync.Mutex
	conn    *websocket.Conn
}

func newAsterWS(cfg *Config, requestedDepth int, venueStatus *asterVenueStatus) *asterWS {
	return &asterWS{cfg: cfg, depth: bookDepthLevel(requestedDepth), venueStatus: venueStatus}
}

// bookDepthLevel clamps a requested depth to the nearest value AsterDex's
// partial-depth stream actually accepts (5, 10, or 20).
func bookDepthLevel(requested int) int {
	switch {
	case requested <= 5:
		return 5
	case requested <= 10:
		return 10
	default:
		return 20
	}
}

// subscribeDepth registers a channel that receives partial-depth updates for
// asterSymbol. Must be called before run.
func (w *asterWS) subscribeDepth(asterSymbol string, ch chan<- asterDepthEvent) {
	w.depthSubs = append(w.depthSubs, depthSub{asterSymbol: asterSymbol, ch: ch})
}

// subscribeAggTrade registers a channel that receives aggTrade updates for
// asterSymbol. Must be called before run.
func (w *asterWS) subscribeAggTrade(asterSymbol string, ch chan<- asterAggTradeEvent) {
	w.tradeSubs = append(w.tradeSubs, tradeSub{asterSymbol: asterSymbol, ch: ch})
}

// subscribeMarkPrice registers a channel that receives markPrice updates for
// asterSymbol. Multiple channels may subscribe to the same symbol (one per
// account trading it) — all of them receive every event. Must be called
// before run.
func (w *asterWS) subscribeMarkPrice(asterSymbol string, ch chan<- asterMarkPriceEvent) {
	w.markPriceSubs = append(w.markPriceSubs, markPriceSub{asterSymbol: asterSymbol, ch: ch})
}

// run is the reconnect loop. It blocks until ctx is cancelled.
func (w *asterWS) run(ctx context.Context) {
	backoff := w.cfg.ReconnectBaseMs
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		if err := w.connect(ctx); err != nil && ctx.Err() == nil {
			log.Printf("aster_ws: %v — reconnecting in %dms", err, backoff)
			w.venueStatus.setMarket(ctx, false)
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > 10*time.Second {
			backoff = w.cfg.ReconnectBaseMs
		}
		ms := int(float64(backoff) * (0.9 + 0.2*rand.Float64()))
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-ctx.Done():
			return
		}
		if backoff*2 < w.cfg.ReconnectMaxMs {
			backoff *= 2
		} else {
			backoff = w.cfg.ReconnectMaxMs
		}
	}
}

// connect dials the shared "/ws" endpoint, subscribes to every registered
// stream via one dynamic SUBSCRIBE frame, then reads until ctx is cancelled
// or an error occurs.
func (w *asterWS) connect(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, w.cfg.AsterWSURL+"/ws", nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}

	w.writeMu.Lock()
	w.conn = conn
	w.writeMu.Unlock()

	defer func() {
		w.writeMu.Lock()
		w.conn = nil
		w.writeMu.Unlock()
		conn.Close()
	}()

	// gorilla's default ping handler pongs but doesn't renew our read deadline.
	conn.SetPingHandler(func(appData string) error {
		if err := conn.SetReadDeadline(time.Now().Add(asterReadTimeout)); err != nil {
			return err
		}
		err := conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(5*time.Second))
		if err == websocket.ErrCloseSent {
			return nil
		}
		return err
	})

	if err := w.subscribeAll(); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	log.Printf("aster_ws: connected — depth(%d)=%v aggTrade=%v markPrice=%v", w.depth, depthSymbols(w.depthSubs), tradeSymbols(w.tradeSubs), markPriceSymbols(w.markPriceSubs))
	w.venueStatus.setMarket(ctx, true)

	go func() { <-ctx.Done(); conn.Close() }()

	return w.readPump(ctx, conn)
}

// subscribeAll sends every registered stream in one SUBSCRIBE frame.
func (w *asterWS) subscribeAll() error {
	streams := streamNames(w.depthSubs, w.tradeSubs, w.markPriceSubs, w.depth)
	if len(streams) == 0 {
		return nil
	}
	return w.writeJSON(map[string]any{
		"method": "SUBSCRIBE",
		"params": streams,
		"id":     time.Now().UnixMilli(),
	})
}

// streamNames builds the AsterDex stream-name list for a SUBSCRIBE frame:
// "<symbol>@depth<depth>@100ms" for every depth sub, "<symbol>@aggTrade" for
// every trade sub, "<symbol>@markPrice@1s" for every distinct markPrice
// symbol (deduped — multiple accounts may share a symbol and must not
// double-subscribe the same stream).
func streamNames(depthSubs []depthSub, tradeSubs []tradeSub, markPriceSubs []markPriceSub, depth int) []string {
	streams := make([]string, 0, len(depthSubs)+len(tradeSubs)+len(markPriceSubs))
	for _, s := range depthSubs {
		streams = append(streams, fmt.Sprintf("%s@depth%d@100ms", strings.ToLower(s.asterSymbol), depth))
	}
	for _, s := range tradeSubs {
		streams = append(streams, fmt.Sprintf("%s@aggTrade", strings.ToLower(s.asterSymbol)))
	}
	seen := make(map[string]bool, len(markPriceSubs))
	for _, s := range markPriceSubs {
		sym := strings.ToLower(s.asterSymbol)
		if seen[sym] {
			continue
		}
		seen[sym] = true
		streams = append(streams, fmt.Sprintf("%s@markPrice@1s", sym))
	}
	return streams
}

// readPump reads messages from conn and dispatches them by event type ("e")
// until an error or ctx cancellation. Non-event frames (the SUBSCRIBE
// acknowledgement `{"id":...,"result":null}`) are silently ignored.
func (w *asterWS) readPump(ctx context.Context, conn *websocket.Conn) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := conn.SetReadDeadline(time.Now().Add(asterReadTimeout)); err != nil {
			return fmt.Errorf("set deadline: %w", err)
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read: %w", err)
		}
		w.dispatch(data)
	}
}

func (w *asterWS) dispatch(data []byte) {
	// probe declares a field for every top-level key that could collide with
	// "e" under encoding/json's case-insensitive fallback matching (notably
	// "E", the event-time number) — without it, an unmarshal into a struct
	// that only claims "e" nondeterministically also matches "E" onto the
	// same string field and fails with a type-mismatch error, since nothing
	// else claims "E" exactly.
	var probe struct {
		EventType string `json:"e"`
		EventTime int64  `json:"E"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return
	}
	switch probe.EventType {
	case "depthUpdate":
		var ev asterDepthEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			log.Printf("aster_ws: depthUpdate parse: %v", err)
			return
		}
		for _, sub := range w.depthSubs {
			if sub.asterSymbol != ev.Symbol {
				continue
			}
			select {
			case sub.ch <- ev:
			default:
			}
			return
		}

	case "aggTrade":
		var ev asterAggTradeEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			log.Printf("aster_ws: aggTrade parse: %v", err)
			return
		}
		for _, sub := range w.tradeSubs {
			if sub.asterSymbol != ev.Symbol {
				continue
			}
			select {
			case sub.ch <- ev:
			default:
			}
			return
		}

	case "markPriceUpdate":
		var ev asterMarkPriceEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			log.Printf("aster_ws: markPriceUpdate parse: %v", err)
			return
		}
		// Fan out to every subscriber of this symbol (no early return) —
		// multiple accounts may trade the same symbol, each with its own
		// position publisher.
		for _, sub := range w.markPriceSubs {
			if sub.asterSymbol != ev.Symbol {
				continue
			}
			select {
			case sub.ch <- ev:
			default:
			}
		}

	default:
		// SUBSCRIBE ack (no "e" field) or an event type we don't consume.
	}
}

func (w *asterWS) writeJSON(v any) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.conn == nil {
		return fmt.Errorf("not connected")
	}
	return w.conn.WriteJSON(v)
}

func depthSymbols(subs []depthSub) []string {
	out := make([]string, len(subs))
	for i, s := range subs {
		out[i] = s.asterSymbol
	}
	return out
}

func tradeSymbols(subs []tradeSub) []string {
	out := make([]string, len(subs))
	for i, s := range subs {
		out[i] = s.asterSymbol
	}
	return out
}

func markPriceSymbols(subs []markPriceSub) []string {
	out := make([]string, len(subs))
	for i, s := range subs {
		out[i] = s.asterSymbol
	}
	return out
}
