package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", defaultConfigPath, "path to aster config YAML")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("aster: config: %v", err)
	}
	if len(cfg.Symbols) == 0 {
		log.Fatal("aster: no symbols configured")
	}

	accounts := cfg.resolvedAccounts()
	log.Printf("aster: venue=%s accounts=%d symbols=%d chain_id=%d",
		cfg.Venue, len(accounts), len(cfg.Symbols), cfg.EIP712Domain.ChainID)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Fetch exchange trading rules once at startup — every configured symbol
	// must resolve to a precision entry or we can't safely format order params.
	info, err := fetchExchangeInfo(ctx, cfg.AsterRestURL)
	if err != nil {
		log.Fatalf("aster: exchangeInfo: %v", err)
	}
	precision := make(map[string]SymbolPrecision, len(cfg.Symbols))
	for _, sym := range cfg.Symbols {
		sp, ok := symbolPrecision(info, sym.AsterSymbol)
		if !ok {
			log.Fatalf("aster: symbol %s (%s) not found in exchangeInfo", sym.AsterSymbol, sym.Symbol)
		}
		precision[sym.Symbol] = sp
	}

	// Quantbook server connection.
	conn := newAsterConn()

	// venueStatus combines the market-data WS (aws) and every account's
	// user-data WS (newUserDataConn, below) into one
	// changes.service.aster.venue_status signal — see venue_status.go.
	venueStatus := newAsterVenueStatus(cfg, accounts, conn.send)

	// AsterDex market-data WebSocket — one connection, subscriptions replayed
	// on reconnect. Created here (before the account loop) so per-account
	// markPrice subscriptions can be registered as accounts are set up below;
	// run() isn't started until every subscription (market + per-account) is
	// registered.
	aws := newAsterWS(cfg, cfg.BookDepth, venueStatus)

	// One livePriceState per configured Quantbook symbol, shared by every
	// account's runPositionPublisher — market data is account-independent,
	// unlike the per-account markPriceCh above. Fed by runMarket below (the
	// mark-price fallback source when AsterDex's own markPrice stream is
	// silent — e.g. on testnet, see livePriceState's doc comment).
	livePrices := make(map[string]*livePriceState, len(cfg.Symbols))
	for _, sym := range cfg.Symbols {
		livePrices[sym.Symbol] = &livePriceState{}
	}

	// Build per-account route sets, exchange clients, and order managers.
	accountRouteSets := make(map[string]*routeSet, len(accounts))
	// Per-account real-fee-ledger channels — orderManager sends deltas here,
	// runPositionPublisher owns and accumulates the ledger. One per account
	// (never process-global), matching accountRouteSets' scoping, so a
	// multi-account config never cross-contaminates one account's fees into
	// another's ledger.
	accountFeeChs := make(map[string]chan feeDelta, len(accounts))
	// Per-account authenticated REST client, needed by the fee-ledger seed to
	// fetch the live current position size that anchors its replay-based
	// reconstruction (see seedFeeLedgerForSymbol).
	accountExchanges := make(map[string]*exchangeClient, len(accounts))
	// Per-account orderManager, needed by the startup open-order
	// reconciliation loop below to call reconcileOpenOrders — the other
	// per-account maps above only carry the pieces individual steps
	// (fee-ledger seeding) need, not the manager itself.
	accountManagers := make(map[string]*orderManager, len(accounts))
	for _, acct := range accounts {
		acct := acct

		rs := newRouteSet()
		accountRouteSets[acct.AccountID] = rs
		log.Printf("aster: account_id=%q signer=%s user=%s", acct.AccountID, acct.SignerAddress, acct.UserAddress)

		exchange, err := newExchangeClient(cfg, acct)
		if err != nil {
			log.Fatalf("aster: %v", err)
		}
		if err := exchange.setPositionModeOneWay(ctx); err != nil {
			log.Printf("aster: account_id=%q WARNING — set one-way position mode failed (may already be one-way): %v", acct.AccountID, err)
		}

		feeCh := make(chan feeDelta, 64)
		accountFeeChs[acct.AccountID] = feeCh
		accountExchanges[acct.AccountID] = exchange

		mgr := newOrderManager(cfg, acct.AccountID, exchange, precision, feeCh, conn.send)
		accountManagers[acct.AccountID] = mgr
		ordersCh := make(chan *Envelope, 256)
		conn.addAccountRoute(acct.AccountID, ordersCh)
		go mgr.run(ctx, ordersCh)

		orderTradeCh := make(chan asterOrderTradeUpdate, 64)
		go mgr.runUserDataListener(ctx, orderTradeCh)

		accountUpdateCh := make(chan asterAccountUpdateEvent, 16)
		markPriceCh := make(chan asterMarkPriceEvent, 16)
		for _, sym := range cfg.Symbols {
			aws.subscribeMarkPrice(sym.AsterSymbol, markPriceCh)
		}
		go runPositionPublisher(ctx, cfg, acct, rs, exchange, accountUpdateCh, markPriceCh, feeCh, livePrices, conn.send, &mgr.positions)

		go newUserDataConn(cfg, acct.AccountID, exchange, orderTradeCh, accountUpdateCh, venueStatus).run(ctx)
	}

	// Seed routes synchronously before continuing so a fast-arriving changes
	// envelope isn't dropped due to an empty route set. runRoutesManager
	// re-seeds in its own goroutine and watches for live changes after this.
	{
		sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if err := seedRoutes(sctx, cfg, accountRouteSets); err != nil {
			log.Printf("aster: initial route seed: %v", err)
		}
		cancel()
	}

	// Reconcile each account's believed-open orders against AsterDex's
	// actual live order state before anything else touches
	// quantbookMap/oidMap/cloidMap — all three start empty on every process
	// start even though orders may genuinely still be resting (or may have
	// already filled/cancelled) on the venue while this connector was down.
	// See reconcile.go/reconcileOpenOrders.
	for acctID, rs := range accountRouteSets {
		mgr, ok := accountManagers[acctID]
		if !ok {
			continue
		}
		for _, rc := range rs.snapshot() {
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			mgr.reconcileOpenOrders(rctx, rc)
			cancel()
		}
	}

	// Seed each account's per-symbol real-fee ledger from durable order
	// history before routes start changing live, so a restart doesn't
	// silently reset "fee paid on my still-open position" back to 0.
	// seededSymbols guards against re-seeding a symbol runRoutesManager sees
	// announced again later (e.g. a route update that doesn't change the
	// symbol) — ownership passes to runRoutesManager's goroutine after this
	// point, so no lock is needed on it.
	seededSymbols := make(map[string]map[string]bool) // account_id -> symbol -> seeded
	for acctID, rs := range accountRouteSets {
		feeCh, ok := accountFeeChs[acctID]
		if !ok {
			continue
		}
		exchange := accountExchanges[acctID]
		seeded := make(map[string]bool)
		seededSymbols[acctID] = seeded
		for _, rc := range rs.snapshot() {
			if seeded[rc.Symbol] {
				continue
			}
			seeded[rc.Symbol] = true
			asterSymbol, ok := coinForSymbol(cfg, rc.Symbol)
			if !ok {
				log.Printf("aster: fee ledger seed for account=%s symbol=%s: unknown aster symbol", acctID, rc.Symbol)
				continue
			}
			sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			val, err := seedFeeLedgerForSymbol(sctx, cfg, rc, exchange, asterSymbol)
			cancel()
			if err != nil {
				log.Printf("aster: fee ledger seed for account=%s symbol=%s: %v", acctID, rc.Symbol, err)
				continue
			}
			feeCh <- feeDelta{symbol: rc.Symbol, delta: val}
		}
	}

	// Routes manager — seeds from Quantbook HTTP API then watches the changes feed.
	go runRoutesManager(ctx, cfg, accountRouteSets, accountFeeChs, seededSymbols, accountExchanges, conn)

	// Market-data subscriptions (depth/aggTrade) for aws, created above.
	for _, sym := range cfg.Symbols {
		depthCh := make(chan asterDepthEvent, 8)
		tradeCh := make(chan asterAggTradeEvent, 32)
		aws.subscribeDepth(sym.AsterSymbol, depthCh)
		aws.subscribeAggTrade(sym.AsterSymbol, tradeCh)
		go runMarket(ctx, cfg, sym, depthCh, tradeCh, livePrices[sym.Symbol], conn.send)
	}
	go aws.run(ctx)
	go venueStatus.run(ctx)

	// Quantbook server connection — blocks until ctx is cancelled.
	conn.reconnectLoop(ctx, cfg)
	log.Println("aster: stopped")
}
