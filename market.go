package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/rs/xid"
)

// livePriceState holds the latest book mid and last trade price for one
// symbol — written by runMarket (the depth/aggTrade path) and read by every
// account's runPositionPublisher on its liveResync tick (see resolveLiveMark
// in positions.go). Same role as cmd/lighter's marketStatsState.
//
// It exists because AsterDex TESTNET never emits <sym>@markPrice@1s (nor
// @markPrice / !markPrice@arr@1s — a SUBSCRIBE for any of them is acked and
// then stays silent, while @depth<N>@100ms and @aggTrade flow normally), and
// its REST premiumIndex mark is minutes stale. Without a proxy, position and
// account unrealized PnL would freeze between fills there. The mid is also
// exactly the ticker envelope's price the terminal UI's ladder uses for its
// own client-side PnL (`tick.last`), so account and ladder agree by
// construction. On mainnet the real mark stream flows and takes precedence
// (see markPriceFreshness).
type livePriceState struct {
	mu     sync.Mutex
	mid    float64 // (best_bid+best_ask)/2 from the latest depth event
	midAt  time.Time
	last   float64 // latest aggTrade price — fallback when the book is one-sided (mid == 0)
	lastAt time.Time
}

// livePrice is a point-in-time copy of livePriceState.
type livePrice struct {
	mid, last     float64
	midAt, lastAt time.Time
}

// setMid records a new book mid. Non-positive values (a one-sided book) are
// ignored so the previous mid stays usable. Safe on a nil receiver.
func (s *livePriceState) setMid(mid float64, at time.Time) {
	if s == nil || mid <= 0 {
		return
	}
	s.mu.Lock()
	s.mid, s.midAt = mid, at
	s.mu.Unlock()
}

// setLast records a new last-trade price. Non-positive values are ignored.
// Safe on a nil receiver.
func (s *livePriceState) setLast(price float64, at time.Time) {
	if s == nil || price <= 0 {
		return
	}
	s.mu.Lock()
	s.last, s.lastAt = price, at
	s.mu.Unlock()
}

// get returns a copy of the current live prices (zero values on a nil
// receiver or before anything has been recorded).
func (s *livePriceState) get() livePrice {
	if s == nil {
		return livePrice{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return livePrice{mid: s.mid, last: s.last, midAt: s.midAt, lastAt: s.lastAt}
}

// runMarket drains depthCh/tradeCh for one symbol and publishes Quantbook
// envelopes: a snapshot+ticker per depth update, and a trade envelope per
// aggTrade. All three share the bare market.<venue>.<symbol> topic,
// distinguished by envelope Type — matching cmd/hyperliquid and cmd/lighter's
// convention (a route's topics.market is a single topic).
//
// It also feeds live (the symbol's shared livePriceState, may be nil) with
// each event's book mid / trade price, for runPositionPublisher's mark-price
// fallback — see livePriceState.
func runMarket(
	ctx context.Context,
	cfg *Config,
	sym SymbolConfig,
	depthCh <-chan asterDepthEvent,
	tradeCh <-chan asterAggTradeEvent,
	live *livePriceState,
	send chan<- *Envelope,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-depthCh:
			if !ok {
				return
			}
			snapshot, ticker, mid, ok := buildDepthEnvelopes(cfg, sym, ev)
			if !ok {
				continue
			}
			live.setMid(mid, time.Now())
			sendMarketEnv(ctx, send, snapshot)
			sendMarketEnv(ctx, send, ticker)
		case ev, ok := <-tradeCh:
			if !ok {
				return
			}
			env, price, ok := buildTradeEnvelope(cfg, sym, ev)
			if !ok {
				continue
			}
			live.setLast(price, time.Now())
			sendMarketEnv(ctx, send, env)
		}
	}
}

// buildDepthEnvelopes converts one partial-depth event into snapshot+ticker
// envelopes, also returning the book mid it computed for the ticker (0 when
// the book is one-sided). ok is false if neither side parsed to any usable
// level.
func buildDepthEnvelopes(cfg *Config, sym SymbolConfig, ev asterDepthEvent) (snapshot, ticker *Envelope, mid float64, ok bool) {
	bids := parseDepthLevels(ev.Bids, "bid")
	asks := parseDepthLevels(ev.Asks, "ask")
	if len(bids) == 0 && len(asks) == 0 {
		return nil, nil, 0, false
	}

	levels := make([]BookLevel, 0, len(bids)+len(asks))
	levels = append(levels, bids...)
	levels = append(levels, asks...)
	snapPayload, _ := json.Marshal(SnapshotPayload{Symbol: sym.Symbol, Book: levels})
	snapshot = asterEnvelope(cfg, TypeSnapshot, marketTopic(cfg, sym), snapPayload)

	var bestBid, bestAsk float64
	if len(bids) > 0 {
		bestBid = bids[0].Price
	}
	if len(asks) > 0 {
		bestAsk = asks[0].Price
	}
	if bestBid > 0 && bestAsk > 0 {
		mid = (bestBid + bestAsk) / 2
	}
	tickerPayload, _ := json.Marshal(TickerPayload{
		Symbol:  sym.Symbol,
		Price:   mid,
		BestBid: bestBid,
		BestAsk: bestAsk,
	})
	ticker = asterEnvelope(cfg, TypeTicker, marketTopic(cfg, sym), tickerPayload)
	return snapshot, ticker, mid, true
}

// parseDepthLevels converts AsterDex's [price,qty] string-pair levels
// (already sorted best-first by the server on the partial-depth stream) into
// Quantbook BookLevels, skipping any entry that fails to parse.
func parseDepthLevels(raw []asterDepthLevel, side string) []BookLevel {
	out := make([]BookLevel, 0, len(raw))
	for _, lvl := range raw {
		price, err := strconv.ParseFloat(lvl[0], 64)
		if err != nil {
			continue
		}
		size, err := strconv.ParseFloat(lvl[1], 64)
		if err != nil {
			continue
		}
		out = append(out, BookLevel{Price: price, Size: size, Side: side})
	}
	return out
}

// buildTradeEnvelope converts one aggTrade event into a trade envelope, also
// returning the parsed trade price. ok is false if price/quantity failed to
// parse.
func buildTradeEnvelope(cfg *Config, sym SymbolConfig, ev asterAggTradeEvent) (env *Envelope, price float64, ok bool) {
	price, err := strconv.ParseFloat(ev.Price, 64)
	if err != nil {
		return nil, 0, false
	}
	size, err := strconv.ParseFloat(ev.Qty, 64)
	if err != nil {
		return nil, 0, false
	}
	payload, _ := json.Marshal(TradePayload{
		Symbol:  sym.Symbol,
		Price:   price,
		Size:    size,
		TradeID: strconv.FormatInt(ev.TradeID, 10),
	})
	return asterEnvelope(cfg, TypeTrade, marketTopic(cfg, sym), payload), price, true
}

func marketTopic(cfg *Config, sym SymbolConfig) string {
	return fmt.Sprintf("market.%s.%s", cfg.Venue, sym.Symbol)
}

func asterEnvelope(cfg *Config, msgType, topic string, payload json.RawMessage) *Envelope {
	return &Envelope{
		ID:      xid.New().String(),
		Type:    msgType,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  cfg.Name,
		Topic:   topic,
		Payload: payload,
	}
}

func sendMarketEnv(ctx context.Context, ch chan<- *Envelope, env *Envelope) {
	select {
	case ch <- env:
	case <-ctx.Done():
	default: // drop if send buffer is full — market data is ephemeral
	}
}
