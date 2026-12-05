package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/rs/xid"
)

// routeSet is a concurrent-safe set of RouteConfigs keyed by route_id.
type routeSet struct {
	mu     sync.RWMutex
	routes map[string]RouteConfig
}

func newRouteSet() *routeSet {
	return &routeSet{routes: make(map[string]RouteConfig)}
}

func (rs *routeSet) set(rc RouteConfig) {
	rs.mu.Lock()
	rs.routes[rc.RouteID] = rc
	rs.mu.Unlock()
}

func (rs *routeSet) delete(routeID string) {
	rs.mu.Lock()
	delete(rs.routes, routeID)
	rs.mu.Unlock()
}

func (rs *routeSet) snapshot() []RouteConfig {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	out := make([]RouteConfig, 0, len(rs.routes))
	for _, rc := range rs.routes {
		out = append(out, rc)
	}
	return out
}

// runRoutesManager seeds per-account route sets from the Quantbook HTTP API on
// startup, then watches the changes feed and applies deltas as they arrive.
// feeChs/seededSymbols let it also trigger replay-based fee-ledger seeding
// (see seedFeeLedgerForSymbol) for any account/symbol pair not already
// seeded at startup — e.g. a route created after this process started. Both
// maps are exclusively owned by this goroutine after main.go hands them off.
func runRoutesManager(ctx context.Context, cfg *Config, routeSets map[string]*routeSet, feeChs map[string]chan feeDelta, seededSymbols map[string]map[string]bool, accountExchanges map[string]*exchangeClient, conn *asterConn) {
	if err := seedRoutes(ctx, cfg, routeSets); err != nil {
		log.Printf("positions: seed failed: %v", err)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case env, ok := <-conn.changesCh:
			if !ok {
				return
			}
			var cp ChangesPayload
			if json.Unmarshal(env.Payload, &cp) != nil {
				continue
			}
			var rc RouteConfig
			if json.Unmarshal(cp.Data, &rc) != nil {
				continue
			}
			if rc.Venue != cfg.Venue {
				continue
			}
			rs, ok := routeSets[rc.AccountID]
			if !ok {
				continue
			}
			if cp.Deleted {
				rs.delete(rc.RouteID)
				log.Printf("positions: route %s removed (account %s)", rc.RouteID, rc.AccountID)
				continue
			}
			rs.set(rc)
			log.Printf("positions: route %s added/updated (account %s)", rc.RouteID, rc.AccountID)

			seeded := seededSymbols[rc.AccountID]
			if seeded == nil {
				seeded = make(map[string]bool)
				seededSymbols[rc.AccountID] = seeded
			}
			if seeded[rc.Symbol] {
				continue
			}
			seeded[rc.Symbol] = true
			feeCh, ok := feeChs[rc.AccountID]
			if !ok {
				continue
			}
			exchange := accountExchanges[rc.AccountID]
			asterSymbol, ok := coinForSymbol(cfg, rc.Symbol)
			if !ok {
				log.Printf("positions: fee ledger seed for account=%s symbol=%s: unknown aster symbol", rc.AccountID, rc.Symbol)
				continue
			}
			go func(rc RouteConfig) {
				sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				val, err := seedFeeLedgerForSymbol(sctx, cfg, rc, exchange, asterSymbol)
				if err != nil {
					log.Printf("positions: fee ledger seed for account=%s symbol=%s: %v", rc.AccountID, rc.Symbol, err)
					return
				}
				select {
				case feeCh <- feeDelta{symbol: rc.Symbol, delta: val}:
				case <-ctx.Done():
				}
			}(rc)
		}
	}
}

// seedRoutes fetches all routes from the Quantbook HTTP API and populates routeSets.
func seedRoutes(ctx context.Context, cfg *Config, routeSets map[string]*routeSet) error {
	req, err := http.NewRequestWithContext(ctx, "GET", quantbookHTTPBase(cfg.QuantbookWSURL)+"/routes", nil)
	if err != nil {
		return err
	}
	// Same bearer auth as the WS dial (APIKeyHeader, conn.go) — a
	// Quantbook server with API-key/session auth enabled otherwise 401s this
	// request, and routeSet stays permanently empty.
	if cfg.QuantbookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.QuantbookAPIKey)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var routes []RouteConfig
	if err := json.NewDecoder(resp.Body).Decode(&routes); err != nil {
		return err
	}
	for _, rc := range routes {
		if rc.Venue != cfg.Venue {
			continue
		}
		rs, ok := routeSets[rc.AccountID]
		if !ok {
			continue
		}
		rs.set(rc)
		log.Printf("positions: seeded route %s → account %s", rc.RouteID, rc.AccountID)
	}
	return nil
}

// quantbookHTTPBase derives the HTTP base URL from the Quantbook WebSocket URL.
// "ws://host:port/ws" → "http://host:port"
func quantbookHTTPBase(wsURL string) string {
	u, err := url.Parse(wsURL)
	if err != nil {
		return ""
	}
	switch u.Scheme {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	}
	u.Path = ""
	u.RawQuery = ""
	return u.String()
}

// accountLiveResyncInterval is how often the last-known account/position
// state is re-published (non-durable) as a safety-net resync for clients
// that missed a live push — independent of, and much more frequent than,
// the durable persistence cadence (see accountDurableWriteInterval).
const accountLiveResyncInterval = 1 * time.Second

// accountDurableWriteInterval is how often the account envelope is
// persisted to Badger (env.Durable=true). Decoupled from
// accountLiveResyncInterval: durability only needs roughly this
// resolution, and writing more often would flood Badger with
// near-duplicate snapshots for no benefit.
const accountDurableWriteInterval = 60 * time.Second

// accountDurableWriteFlatInterval is the durable-write cadence used while
// the account has no open positions. Every durable write mints a fresh
// envelope ID rather than overwriting a prior one, so leaving a flat
// account (state that isn't changing) on the 60s cadence would accumulate
// unbounded near-duplicate history in Badger. Throttling to this much
// slower interval still leaves a sparse trail of balance snapshots for idle
// stretches — see the durableWrite ticker case in runPositionPublisher.
const accountDurableWriteFlatInterval = 15 * time.Minute

// markPriceFreshness bounds how long the last real markPriceCh tick is
// trusted over the live book mid (see resolveLiveMark). AsterDex's
// markPrice@1s stream ticks at 1 Hz on mainnet, so 5s tolerates a few
// dropped ticks or one short aster_ws reconnect (reconnect_base_ms backoff)
// without flapping to the proxy, while still switching to the mid within a
// handful of liveResync ticks when the stream is genuinely silent — as it
// always is on AsterDex TESTNET (see livePriceState's doc comment in
// market.go). A package var, not a const, so tests can shrink it instead of
// sleeping 5s; runPositionPublisher reads it once into a local at start.
var markPriceFreshness = 5 * time.Second

// markSample is the last real markPriceCh tick seen for one symbol.
type markSample struct {
	price float64
	at    time.Time
}

// recomputeUnrealizedPnL sets p.MarkPrice to mark and recomputes
// p.UnrealizedPnL against it (same formula as cmd/sandbox/positions.go's
// positionTracker.payload). A flat position's PnL is forced to 0 — mark
// price is meaningless against no size.
func recomputeUnrealizedPnL(p *PositionPayload, mark float64) {
	p.MarkPrice = mark
	switch p.Side {
	case "long":
		p.UnrealizedPnL = (mark - p.EntryPrice) * p.Size
	case "short":
		p.UnrealizedPnL = (p.EntryPrice - mark) * p.Size
	default:
		p.UnrealizedPnL = 0
	}
}

// resolveLiveMark picks the mark price to use for one symbol, in priority
// order: (1) a real markPriceCh tick, if seen within freshness of now; (2)
// the live book mid (from livePriceState, fed by runMarket's depth stream —
// exactly what the terminal UI's ladder uses for its own client-side PnL,
// see PositionTab.svelte/PositionMap.svelte, so this keeps the ladder and
// the account view in agreement); (3) the live last-trade price, when the
// book is one-sided (mid == 0); (4) a stale real tick, which still beats
// falling all the way back to a REST snapshot. ok is false only when no
// mark is known at all yet (fresh connector, symbol never seen a tick).
func resolveLiveMark(real markSample, hasReal bool, live *livePriceState, now time.Time, freshness time.Duration) (float64, bool) {
	if hasReal && now.Sub(real.at) <= freshness {
		return real.price, true
	}
	lp := live.get()
	if lp.mid > 0 {
		return lp.mid, true
	}
	if lp.last > 0 {
		return lp.last, true
	}
	if hasReal {
		return real.price, true
	}
	return 0, false
}

// refreshMarkPrices applies resolveLiveMark to every non-flat symbol in
// state, replacing each with an updated copy carrying the resolved mark and
// recomputed UnrealizedPnL — the per-liveResync-tick equivalent of
// cmd/lighter's refreshMarkPrices (orders.go), needed here because
// ACCOUNT_UPDATE and markPriceCh only refresh a symbol's PnL on an event,
// not continuously. Flat symbols and symbols with no live mark at all
// (resolveLiveMark's ok == false) are left untouched.
func refreshMarkPrices(state map[string]*PositionPayload, realMarks map[string]markSample, livePrices map[string]*livePriceState, now time.Time, freshness time.Duration) {
	for symbol, payload := range state {
		if payload.Side == "flat" {
			continue
		}
		mark, ok := resolveLiveMark(realMarks[symbol], hasMarkSample(realMarks, symbol), livePrices[symbol], now, freshness)
		if !ok {
			continue
		}
		updated := *payload
		recomputeUnrealizedPnL(&updated, mark)
		state[symbol] = &updated
	}
}

// hasMarkSample reports whether realMarks holds an entry for symbol — a
// small helper so refreshMarkPrices' map lookup reads the same way as the
// "comma ok" idiom used everywhere else in this file.
func hasMarkSample(realMarks map[string]markSample, symbol string) bool {
	_, ok := realMarks[symbol]
	return ok
}

// runPositionPublisher seeds current positions via REST at startup, then
// applies live ACCOUNT_UPDATE deltas as they arrive.
//
// Mark price sourcing: markPriceCh (<sym>@markPrice@1s) is the primary
// source when it's flowing (mainnet). But it isn't guaranteed to — AsterDex
// TESTNET was found to never emit it at all (subscribe acks, then silence,
// for @markPrice@1s/@markPrice/!markPrice@arr@1s alike), while its REST
// premiumIndex mark sits minutes stale. Without a fallback, mark_price and
// unrealized_pnl would then only ever change on an actual ACCOUNT_UPDATE
// (fill), producing exactly the "frozen for a while, then jumps" symptom
// this was built to fix. So every liveResync tick also runs
// refreshMarkPrices, which falls back to the live book mid/last-trade price
// (livePrices, fed by runMarket's depth/aggTrade stream in market.go — see
// resolveLiveMark) whenever no real tick has been seen within
// markPriceFreshness. The real tick still wins whenever it's actually
// ticking, so mainnet behaviour is unchanged.
//
// Unlike cmd/hyperliquid's clearinghouseState or cmd/lighter's account_all —
// both full snapshots pushed on every update — AsterDex's ACCOUNT_UPDATE is a
// delta: only positions that changed appear in a given event, and (per
// standard Binance-Futures-compatible semantics) a position that closes
// still appears once more with pa="0" rather than simply vanishing from the
// array. That means the hyperliquid/lighter "lastOpen" cross-event diffing
// pattern (an absent symbol ⇒ synthesize a flat envelope) would be actively
// wrong here — a symbol merely absent from THIS event because it didn't
// change would be misread as closed. So flat detection here is entirely
// local to each entry (Amount parses to 0), not cross-event.
//
// It's also why REST seeding is needed at all: ACCOUNT_UPDATE pushes nothing
// on connect, so without it a freshly (re)started connector would show no
// positions until the next trade/funding event on the account.
func runPositionPublisher(
	ctx context.Context,
	cfg *Config,
	acct AccountConfig,
	rs *routeSet,
	exchange *exchangeClient,
	accountCh <-chan asterAccountUpdateEvent,
	markPriceCh <-chan asterMarkPriceEvent,
	feeCh <-chan feeDelta,
	livePrices map[string]*livePriceState,
	send chan<- *Envelope,
	positions *sync.Map,
) {
	asterToQuantbook := make(map[string]string, len(cfg.Symbols))
	for _, s := range cfg.Symbols {
		asterToQuantbook[s.AsterSymbol] = s.Symbol
	}

	funding := newFundingTracker()
	seedFunding := func() {
		entries, err := exchange.fetchFundingIncome(ctx, time.Now().Add(-fundingLookback).UnixMilli())
		if err != nil {
			log.Printf("positions: funding income fetch failed: %v", err)
			return
		}
		funding.addIncome(entries, asterToQuantbook)
	}

	// freshness is read once — see markPriceFreshness's doc comment on why
	// it's a package var (test-only mutation) rather than a plain const.
	freshness := markPriceFreshness

	// ledger holds the real cumulative fee paid on each symbol's current
	// still-open position, since it was last flat — see the feeCh case below.
	// Reset is per-entry (not a cross-event lastOpen/curOpen diff like
	// hyperliquid/lighter) because ACCOUNT_UPDATE is a delta feed: a symbol's
	// own entry reports pa="0" on close, rather than the symbol vanishing
	// from the event — see the package doc comment above on why cross-event
	// diffing would be wrong here.
	ledger := make(map[string]float64)

	// state holds the last fully-known payload per symbol, updated in place
	// by whichever of the four sources below fires: the initial REST seed,
	// live ACCOUNT_UPDATE deltas (side/size/entry/uPnL), live markPriceCh WS
	// ticks, and the per-liveResync-tick refreshMarkPrices fallback (book
	// mid/last-trade, see resolveLiveMark) — the latter two both keep
	// mark_price/unrealized_pnl live between ACCOUNT_UPDATE events, on
	// mainnet and on venues/environments (AsterDex TESTNET) where the real
	// markPrice stream never ticks at all. liq_price/margin only ever come
	// from REST (AsterDex has no WS push for them) — refreshed on demand
	// right after an ACCOUNT_UPDATE, not on a blind interval, since that's
	// exactly when they can actually change.
	state := make(map[string]*PositionPayload, len(cfg.Symbols))
	// realMarks holds the last real markPriceCh tick per symbol, so
	// resolveLiveMark can prefer it over the book-mid/last-trade proxy while
	// it's fresh (see markPriceFreshness) — and so a REST refresh
	// (applyPositionRiskEntries) never regresses a live mark back to a
	// snapshot taken moments earlier.
	realMarks := make(map[string]markSample, len(cfg.Symbols))
	// liveMarkFor resolves the mark to use for symbol right now, given
	// whatever real tick and live book price are currently known.
	liveMarkFor := func(symbol string) (float64, bool) {
		return resolveLiveMark(realMarks[symbol], hasMarkSample(realMarks, symbol), livePrices[symbol], time.Now(), freshness)
	}
	// usingProxyMark tracks, per symbol, whether the last resolved mark came
	// from the book-mid/last-trade proxy rather than a real tick — purely so
	// the log below only fires on the transition, not every tick.
	usingProxyMark := make(map[string]bool, len(cfg.Symbols))
	logMarkSource := func(symbol string, real bool) {
		proxy := !real
		if usingProxyMark[symbol] == proxy {
			return
		}
		usingProxyMark[symbol] = proxy
		if proxy {
			log.Printf("positions: %s: no fresh markPrice tick in %s — using book mid/last trade as mark", symbol, freshness)
		} else {
			log.Printf("positions: %s: real markPrice tick resumed", symbol)
		}
	}
	var lastDurableWrite time.Time // see accountDurableWriteFlatInterval

	// applyPositionRiskEntries maps a positionRisk snapshot onto state/ledger
	// and publishes each symbol — the "apply" half of a positionRisk refresh,
	// split out from fetching so the fetch itself (the slow, network-bound
	// part) can run off the main goroutine (see restResultCh below) while
	// this, which touches shared state, always runs on it.
	applyPositionRiskEntries := func(entries []PositionRiskEntry) {
		routes := rs.snapshot()
		for _, e := range entries {
			symbol, ok := asterToQuantbook[e.Symbol]
			if !ok {
				continue
			}
			payload := buildPositionPayloadFromPositionRisk(symbol, e)
			if payload == nil {
				continue
			}
			cached, hadCached := state[symbol]
			// A REST positionRisk snapshot's own markPrice/unRealizedProfit
			// can itself be stale (e.g. AsterDex TESTNET's premiumIndex,
			// observed minutes old) or simply older than a live tick that
			// landed after the request went out — so whenever a live mark is
			// known for this symbol, it wins over what the snapshot reports,
			// same as the accountCh case below.
			if mark, ok := liveMarkFor(symbol); ok {
				recomputeUnrealizedPnL(payload, mark)
			}
			if hadCached && cached.Side != "flat" && payload.Side == "flat" {
				ledger[symbol] = 0
			}
			payload.Fee = ledger[symbol]
			if rc, ok := firstRouteForSymbol(routes, symbol); ok {
				payload.FeePercent = rc.TakerFeePercent
			}
			state[symbol] = payload
			positions.Store(symbol, signedQty(payload.Side, payload.Size))
			publishPosition(ctx, cfg, routes, symbol, payload, send)
		}
	}

	// seedFromPositionRisk fetches and applies synchronously — used only for
	// the one-time startup seed below, where blocking is expected and fine.
	// The steady-state per-ACCOUNT_UPDATE refresh instead goes through
	// startRestRefresh/restResultCh (see below) so it never blocks this
	// goroutine's select loop.
	seedFromPositionRisk := func() {
		entries, err := exchange.fetchPositionRisk(ctx)
		if err != nil {
			log.Printf("positions: positionRisk fetch failed: %v", err)
			return
		}
		applyPositionRiskEntries(entries)
	}

	// accountInfo holds the last successfully fetched GET /fapi/v3/account
	// snapshot — nil until the first fetch succeeds, so buildAccountPayload
	// can tell "not yet known" (dynamic fields omitted) from "known zero".
	var accountInfo *AccountInfoResponse
	seedAccountInfo := func() {
		info, err := exchange.fetchAccountInfo(ctx)
		if err != nil {
			log.Printf("positions: account info fetch failed: %v", err)
			return
		}
		accountInfo = info
	}

	// Publish once immediately with static fields only, so the account shows
	// up in the Accounts tab even before the REST seeds below complete.
	publishAccount(ctx, cfg, acct, accountInfo, state, false, send)

	seedFromPositionRisk()
	seedAccountInfo()
	seedFunding()
	publishAccount(ctx, cfg, acct, accountInfo, state, false, send)

	// restRefreshResult carries a background REST refresh's raw results back
	// to the single owning goroutine — see startRestRefresh.
	type restRefreshResult struct {
		info       *AccountInfoResponse
		infoErr    error
		entries    []PositionRiskEntry
		entriesErr error
		income     []incomeEntry
		incomeErr  error
	}
	restResultCh := make(chan restRefreshResult, 1)
	refreshInFlight := false
	refreshPending := false

	// startRestRefresh kicks off exchange.fetchAccountInfo/fetchPositionRisk
	// in the background and feeds the raw results back over restResultCh, so
	// an ACCOUNT_UPDATE never has to block this goroutine (and therefore the
	// liveResync ticker and markPriceCh alongside it) on however long
	// AsterDex's REST API takes to respond — that blocking was the actual
	// cause of "account lags behind position": both REST calls ran inline in
	// the accountCh case below, so a slow response there stalled position
	// updates too (they just caught up in an unnoticeable burst once
	// unblocked, while account's single post-refresh publish made the stall
	// obvious). refreshInFlight/refreshPending coalesce bursts of
	// ACCOUNT_UPDATE events into at most one extra fetch queued behind
	// whichever is already running, rather than firing one per event.
	var startRestRefresh func()
	startRestRefresh = func() {
		if refreshInFlight {
			refreshPending = true
			return
		}
		refreshInFlight = true
		go func() {
			info, infoErr := exchange.fetchAccountInfo(ctx)
			entries, entriesErr := exchange.fetchPositionRisk(ctx)
			income, incomeErr := exchange.fetchFundingIncome(ctx, time.Now().Add(-fundingLookback).UnixMilli())
			select {
			case restResultCh <- restRefreshResult{info: info, infoErr: infoErr, entries: entries, entriesErr: entriesErr, income: income, incomeErr: incomeErr}:
			case <-ctx.Done():
			}
		}()
	}

	liveResync := time.NewTicker(accountLiveResyncInterval)
	defer liveResync.Stop()
	durableWrite := time.NewTicker(accountDurableWriteInterval)
	defer durableWrite.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case res, ok := <-restResultCh:
			if !ok {
				return
			}
			if res.infoErr != nil {
				log.Printf("positions: account info fetch failed: %v", res.infoErr)
			} else {
				accountInfo = res.info
			}
			if res.incomeErr != nil {
				log.Printf("positions: funding income fetch failed: %v", res.incomeErr)
			} else {
				funding.addIncome(res.income, asterToQuantbook)
			}
			if res.entriesErr != nil {
				log.Printf("positions: positionRisk fetch failed: %v", res.entriesErr)
			} else {
				applyPositionRiskEntries(res.entries)
			}
			publishAccount(ctx, cfg, acct, accountInfo, state, false, send)
			refreshInFlight = false
			if refreshPending {
				refreshPending = false
				startRestRefresh()
			}
		case <-liveResync.C:
			now := time.Now()
			refreshMarkPrices(state, realMarks, livePrices, now, freshness)
			for symbol, payload := range state {
				updated := *payload
				funding.decorate(&updated)
				state[symbol] = &updated
			}
			for symbol, payload := range state {
				if payload.Side == "flat" {
					continue
				}
				real, hasReal := realMarks[symbol]
				logMarkSource(symbol, hasReal && now.Sub(real.at) <= freshness)
			}
			republishPositionState(ctx, cfg, rs, state, send)
			publishAccount(ctx, cfg, acct, accountInfo, state, false, send)
		case <-durableWrite.C:
			if hasOpenPosition(state) || time.Since(lastDurableWrite) >= accountDurableWriteFlatInterval {
				publishAccount(ctx, cfg, acct, accountInfo, state, true, send)
				lastDurableWrite = time.Now()
			}
		case fd, ok := <-feeCh:
			if !ok {
				return
			}
			ledger[fd.symbol] += fd.delta
			if cur, exists := state[fd.symbol]; exists {
				updated := *cur
				updated.Fee = ledger[fd.symbol]
				state[fd.symbol] = &updated
				publishPosition(ctx, cfg, rs.snapshot(), fd.symbol, &updated, send)
			}
			publishAccount(ctx, cfg, acct, accountInfo, state, false, send)
		case ev, ok := <-markPriceCh:
			if !ok {
				return
			}
			symbol, ok := asterToQuantbook[ev.Symbol]
			if !ok {
				continue
			}
			cur, ok := state[symbol]
			if !ok {
				continue // no baseline yet — nothing to enrich
			}
			mark, err := strconv.ParseFloat(ev.MarkPrice, 64)
			if err != nil {
				continue
			}
			updated := *cur
			funding.setRate(symbol, ev)
			// Recompute unrealized PnL against the new mark price — it would
			// otherwise stay frozen at whatever the last trade/REST snapshot
			// reported while mark price keeps ticking live.
			recomputeUnrealizedPnL(&updated, mark)
			funding.decorate(&updated)
			state[symbol] = &updated
			realMarks[symbol] = markSample{price: mark, at: time.Now()}
			publishPosition(ctx, cfg, rs.snapshot(), symbol, &updated, send)
			// A real tick is exactly the kind of event lighter's account
			// stays in lockstep with (see cmd/lighter/orders.go's liveResync
			// case) — publish account too so it doesn't visibly lag position
			// between liveResync ticks.
			publishAccount(ctx, cfg, acct, accountInfo, state, false, send)
		case ev, ok := <-accountCh:
			if !ok {
				return
			}
			// No REST calls on this path — buildPositionPayloadFromAccountUpdate
			// and publishAccount below use only the WS push plus whatever
			// accountInfo/state already hold, so this case never blocks the
			// select loop. Refreshing liq_price/margin/balance from REST is
			// kicked off via startRestRefresh instead, entirely off this
			// goroutine — see its doc comment for why that used to be the
			// cause of account (and, less visibly, position) lagging behind
			// live ticks whenever AsterDex's REST API was slow to respond.
			routes := rs.snapshot()
			if len(routes) == 0 {
				publishAccount(ctx, cfg, acct, accountInfo, state, false, send)
				startRestRefresh()
				continue
			}
			for _, p := range ev.A.Positions {
				symbol, ok := asterToQuantbook[p.Symbol]
				if !ok {
					continue
				}
				payload := buildPositionPayloadFromAccountUpdate(symbol, p)
				if payload == nil {
					continue
				}
				cached, hadCached := state[symbol]
				if hadCached {
					payload.MarkPrice = cached.MarkPrice
					payload.LiqPrice = cached.LiqPrice
					payload.Margin = cached.Margin
				}
				// ACCOUNT_UPDATE's own "up" (UnrealizedPnL, already applied
				// by buildPositionPayloadFromAccountUpdate above) is computed
				// by the venue against ITS mark price at event time — which
				// on AsterDex TESTNET can be minutes stale (see
				// livePriceState's doc comment). Whenever a live mark is
				// known for this symbol, prefer it — same guard as
				// applyPositionRiskEntries, using the fresh entry/size this
				// event just reported.
				if mark, ok := liveMarkFor(symbol); ok {
					recomputeUnrealizedPnL(payload, mark)
				}
				if hadCached && cached.Side != "flat" && payload.Side == "flat" {
					ledger[symbol] = 0
				}
				payload.Fee = ledger[symbol]
				if rc, ok := firstRouteForSymbol(routes, symbol); ok {
					payload.FeePercent = rc.TakerFeePercent
				}
				state[symbol] = payload
				positions.Store(symbol, signedQty(payload.Side, payload.Size))
				publishPosition(ctx, cfg, routes, symbol, payload, send)
			}
			publishAccount(ctx, cfg, acct, accountInfo, state, false, send)
			// Refresh liq_price/margin (and mark_price, until the first WS
			// tick arrives) plus balance now that the position actually
			// changed — asynchronously, see startRestRefresh.
			startRestRefresh()
		}
	}
}

// publishPosition publishes payload on position.<venue>.<route_id>.<symbol>
// for every route in routes whose symbol matches. Marshals per-route (rather
// than once, reused across routes) because FeePercent is matched-route-specific
// — two routes on the same symbol can carry different configured fee rates.
func publishPosition(ctx context.Context, cfg *Config, routes []RouteConfig, symbol string, payload *PositionPayload, send chan<- *Envelope) {
	for _, rc := range routes {
		if rc.Symbol != symbol {
			continue
		}
		p := *payload
		p.FeePercent = rc.TakerFeePercent
		raw, _ := json.Marshal(p)
		env := &Envelope{
			ID:      xid.New().String(),
			Type:    TypePosition,
			Version: "1.1",
			TS:      time.Now().UnixNano(),
			Source:  cfg.Name,
			Topic:   fmt.Sprintf("position.%s.%s.%s", cfg.Venue, rc.RouteID, symbol),
			Payload: json.RawMessage(raw),
		}
		// Unlike book/trade ticks, a position update is not ephemeral — a
		// dropped flat delta means the UI never learns the position closed.
		// Use the non-dropping order-envelope send instead of sendMarketEnv,
		// and see republishPositionState for the periodic resync that covers
		// a client that was disconnected when the update was published.
		sendOrderEnv(ctx, send, env)
	}
}

// firstRouteForSymbol returns the first route in routes matching symbol, for
// use where a single representative FeePercent is needed outside a per-route
// loop (e.g. the payload cached into state/passed to buildAccountPayload).
// When more than one route configures a different fee_percent for the same
// symbol, this is an accepted, documented ambiguity — first match wins.
func firstRouteForSymbol(routes []RouteConfig, symbol string) (RouteConfig, bool) {
	for _, rc := range routes {
		if rc.Symbol == symbol {
			return rc, true
		}
	}
	return RouteConfig{}, false
}

// republishPositionState resends the last known payload (open or flat) for
// every tracked symbol. Position updates are delivered
// live only, to whichever clients are subscribed at publish time — a client
// that's disconnected right then (e.g. a laptop woken from standby) misses
// that update permanently, since nothing else ever repeats it, and is left
// showing a stale position indefinitely. Called on the same ticker as the
// account heartbeat in runPositionPublisher so any such gap is closed within
// one interval of reconnecting.
func republishPositionState(ctx context.Context, cfg *Config, rs *routeSet, state map[string]*PositionPayload, send chan<- *Envelope) {
	if len(state) == 0 {
		return
	}
	routes := rs.snapshot()
	if len(routes) == 0 {
		return
	}
	for symbol, payload := range state {
		publishPosition(ctx, cfg, routes, symbol, payload, send)
	}
}

// resolvedAccountID returns acct's AccountID, defaulting to "account-1" when
// unset — the single-account yaml shorthand never populates AccountID, but
// AccountPayload.AccountID is required on the wire.
func resolvedAccountID(acct AccountConfig) string {
	if acct.AccountID != "" {
		return acct.AccountID
	}
	return "account-1"
}

// buildAccountPayload maps acct's static config, info (nil until the first
// successful GET /fapi/v3/account fetch), and the live aggregate unrealized
// PnL already tracked in state into an AccountPayload. unrealized_pnl is
// summed from state rather than info's own field — state is updated by
// ACCOUNT_UPDATE deltas, real markPriceCh ticks, and the per-liveResync-tick
// refreshMarkPrices fallback (see resolveLiveMark), so it stays live between
// REST refreshes even when the real markPrice stream never ticks at all
// (e.g. AsterDex TESTNET). equity is derived the same way — balance (wallet
// balance, which doesn't move with mark price) plus the just-summed live
// unrealized_pnl — rather than taken from info.TotalMarginBalance directly:
// that field is only as fresh as the last REST/ACCOUNT_UPDATE-triggered
// refresh, so it would freeze between events the same way position
// UnrealizedPnL did before the markPriceCh/refreshMarkPrices recomputes were
// added. balance/available_balance still only ever come from REST — unlike
// equity, they don't move with mark price.
// hasOpenPosition reports whether state holds at least one non-flat
// position, mirroring the same filter buildAccountPayload uses to populate
// AccountPayload.Positions.
func hasOpenPosition(state map[string]*PositionPayload) bool {
	for _, p := range state {
		if p.Side != "flat" {
			return true
		}
	}
	return false
}

func buildAccountPayload(cfg *Config, acct AccountConfig, info *AccountInfoResponse, state map[string]*PositionPayload) *AccountPayload {
	payload := &AccountPayload{
		AccountID:   resolvedAccountID(acct),
		Venue:       cfg.Venue,
		Wallet:      acct.UserAddress,
		SlippagePct: cfg.SlippagePct,
		BookDepth:   cfg.BookDepth,
	}
	for _, p := range state {
		payload.UnrealizedPnL += p.UnrealizedPnL
		if p.Side != "flat" {
			payload.Positions = append(payload.Positions, *p)
			payload.TotalFee += p.Fee
		}
	}
	// state is a map, whose iteration order Go randomizes on every pass —
	// sort by symbol for deterministic output, matching lighter's
	// openPositions(), so the UI's positions list doesn't reorder itself on
	// every publish.
	sort.Slice(payload.Positions, func(i, j int) bool { return payload.Positions[i].Symbol < payload.Positions[j].Symbol })
	if info != nil {
		payload.Balance, _ = strconv.ParseFloat(info.TotalWalletBalance, 64)
		payload.AvailableBalance, _ = strconv.ParseFloat(info.AvailableBalance, 64)
		payload.Equity = payload.Balance + payload.UnrealizedPnL
	}
	return payload
}

// publishAccount publishes an account envelope for acct on
// account.<venue>.<account_id>, using the guaranteed-delivery send — an
// account update must not be silently dropped, same reasoning as position
// updates (see publishPosition's comment). durable marks the envelope for
// persistence — only the account heartbeat tick does this (see
// runPositionPublisher), so live per-event/startup publishes don't flood
// Badger with near-duplicate snapshots.
func publishAccount(ctx context.Context, cfg *Config, acct AccountConfig, info *AccountInfoResponse, state map[string]*PositionPayload, durable bool, send chan<- *Envelope) {
	payload := buildAccountPayload(cfg, acct, info, state)
	raw, _ := json.Marshal(payload)
	env := &Envelope{
		ID:      xid.New().String(),
		Type:    TypeAccount,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  cfg.Name,
		Topic:   fmt.Sprintf("account.%s.%s", cfg.Venue, payload.AccountID),
		Payload: json.RawMessage(raw),
	}
	if durable {
		env.Durable = true
		// 0 = let the Quantbook server apply its account_ttl_seconds default.
		env.TTL = cfg.AccountTTLSeconds
	}
	sendOrderEnv(ctx, send, env)
}

// buildPositionPayloadFromAccountUpdate maps one ACCOUNT_UPDATE position
// delta. markPrice/liqPrice aren't present in this event (see the note on
// runPositionPublisher) and are left zero.
func buildPositionPayloadFromAccountUpdate(symbol string, p asterPosition) *PositionPayload {
	amt, err := strconv.ParseFloat(p.Amount, 64)
	if err != nil {
		return nil
	}
	payload := &PositionPayload{Symbol: symbol, Side: sideFromSignedAmount(amt), Size: absFloat(amt)}
	payload.EntryPrice, _ = strconv.ParseFloat(p.EntryPrice, 64)
	payload.UnrealizedPnL, _ = strconv.ParseFloat(p.UnrealizedPnL, 64)
	return payload
}

// buildPositionPayloadFromPositionRisk maps one GET /fapi/v3/positionRisk
// entry — richer than the WS delta (includes markPrice/liqPrice), used only
// for the initial startup seed.
func buildPositionPayloadFromPositionRisk(symbol string, e PositionRiskEntry) *PositionPayload {
	amt, err := strconv.ParseFloat(e.PositionAmt, 64)
	if err != nil {
		return nil
	}
	payload := &PositionPayload{Symbol: symbol, Side: sideFromSignedAmount(amt), Size: absFloat(amt)}
	payload.EntryPrice, _ = strconv.ParseFloat(e.EntryPrice, 64)
	payload.UnrealizedPnL, _ = strconv.ParseFloat(e.UnrealizedProfit, 64)
	payload.MarkPrice, _ = strconv.ParseFloat(e.MarkPrice, 64)
	payload.LiqPrice, _ = strconv.ParseFloat(e.LiquidationPrice, 64)
	if e.MarginType == "isolated" {
		payload.Margin, _ = strconv.ParseFloat(e.IsolatedMargin, 64)
	}
	return payload
}

func sideFromSignedAmount(amt float64) string {
	switch {
	case amt > 0:
		return "long"
	case amt < 0:
		return "short"
	default:
		return "flat"
	}
}

func absFloat(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}
