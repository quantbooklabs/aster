package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBuildPositionPayloadFromAccountUpdate(t *testing.T) {
	cases := []struct {
		name       string
		amt        string
		wantSide   string
		wantSize   float64
		wantParsed bool
	}{
		{"long", "1.5", "long", 1.5, true},
		{"short", "-0.75", "short", 0.75, true},
		{"flat", "0", "flat", 0, true},
		{"unparseable", "not-a-number", "", 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := buildPositionPayloadFromAccountUpdate("BTC-USDT", asterPosition{
				Symbol: "BTCUSDT", Amount: tc.amt, EntryPrice: "63000", UnrealizedPnL: "12.5",
			})
			if !tc.wantParsed {
				if got != nil {
					t.Fatalf("expected nil for unparseable amount, got %+v", got)
				}
				return
			}
			if got == nil {
				t.Fatal("expected non-nil payload")
			}
			if got.Symbol != "BTC-USDT" || got.Side != tc.wantSide || got.Size != tc.wantSize {
				t.Errorf("got = %+v, want Symbol=BTC-USDT Side=%s Size=%v", got, tc.wantSide, tc.wantSize)
			}
			if got.EntryPrice != 63000 || got.UnrealizedPnL != 12.5 {
				t.Errorf("EntryPrice/UnrealizedPnL = %v/%v, want 63000/12.5", got.EntryPrice, got.UnrealizedPnL)
			}
			// ACCOUNT_UPDATE carries no mark/liq price — must stay zero.
			if got.MarkPrice != 0 || got.LiqPrice != 0 {
				t.Errorf("MarkPrice/LiqPrice = %v/%v, want 0/0 (not present in ACCOUNT_UPDATE)", got.MarkPrice, got.LiqPrice)
			}
		})
	}
}

func TestBuildPositionPayloadFromPositionRisk(t *testing.T) {
	got := buildPositionPayloadFromPositionRisk("BTC-USDT", PositionRiskEntry{
		Symbol: "BTCUSDT", PositionAmt: "-2", EntryPrice: "63000", MarkPrice: "63100",
		UnrealizedProfit: "-200", LiquidationPrice: "70000", MarginType: "isolated", IsolatedMargin: "500",
	})
	if got == nil {
		t.Fatal("expected non-nil payload")
	}
	if got.Side != "short" || got.Size != 2 {
		t.Errorf("Side/Size = %s/%v, want short/2", got.Side, got.Size)
	}
	if got.MarkPrice != 63100 || got.LiqPrice != 70000 {
		t.Errorf("MarkPrice/LiqPrice = %v/%v, want 63100/70000", got.MarkPrice, got.LiqPrice)
	}
	if got.Margin != 500 {
		t.Errorf("Margin = %v, want 500 (isolated)", got.Margin)
	}
}

func TestBuildPositionPayloadFromPositionRiskCrossMarginHasNoMargin(t *testing.T) {
	got := buildPositionPayloadFromPositionRisk("BTC-USDT", PositionRiskEntry{
		Symbol: "BTCUSDT", PositionAmt: "1", EntryPrice: "63000", MarginType: "cross", IsolatedMargin: "999",
	})
	if got.Margin != 0 {
		t.Errorf("Margin = %v, want 0 for cross margin (isolatedMargin field is meaningless here)", got.Margin)
	}
}

func TestSideFromSignedAmount(t *testing.T) {
	cases := []struct {
		amt  float64
		want string
	}{{1, "long"}, {0.0001, "long"}, {-1, "short"}, {-0.0001, "short"}, {0, "flat"}}
	for _, tc := range cases {
		if got := sideFromSignedAmount(tc.amt); got != tc.want {
			t.Errorf("sideFromSignedAmount(%v) = %q, want %q", tc.amt, got, tc.want)
		}
	}
}

func TestPublishPositionMatchesRouteBySymbol(t *testing.T) {
	send := make(chan *Envelope, 4)
	cfg := &Config{Venue: "aster", Name: "aster"}
	routes := []RouteConfig{
		{RouteID: "r1", Symbol: "BTC-USDT", Venue: "aster"},
		{RouteID: "r2", Symbol: "ETH-USDT", Venue: "aster"},
	}
	payload := &PositionPayload{Symbol: "BTC-USDT", Side: "long", Size: 1}

	publishPosition(context.Background(), cfg, routes, "BTC-USDT", payload, send)

	select {
	case env := <-send:
		if env.Topic != "position.aster.r1.BTC-USDT" {
			t.Errorf("Topic = %q, want position.aster.r1.BTC-USDT", env.Topic)
		}
		if env.Durable {
			t.Error("position envelopes should not be durable")
		}
		var p PositionPayload
		json.Unmarshal(env.Payload, &p)
		if p.Side != "long" {
			t.Errorf("payload.Side = %q, want long", p.Side)
		}
	default:
		t.Fatal("expected an envelope for the matching r1 route")
	}
	select {
	case env := <-send:
		t.Fatalf("unexpected extra envelope for non-matching route: %s", env.Topic)
	default:
	}
}

// newTestPositionPublisher wires up a runPositionPublisher instance against
// an httptest server serving both /fapi/v3/positionRisk (whose response can
// be swapped mid-test via the returned setResp func, mirroring the
// exchange's account state actually changing between REST calls) and
// /fapi/v3/account (a fixed balance, so equity is assertable — see
// setAccountInfo to change it mid-test).
func newTestPositionPublisher(t *testing.T, initial []PositionRiskEntry) (
	setResp func([]PositionRiskEntry),
	accountCh chan asterAccountUpdateEvent,
	markPriceCh chan asterMarkPriceEvent,
	feeCh chan feeDelta,
	livePrices map[string]*livePriceState,
	send chan *Envelope,
) {
	t.Helper()
	var mu sync.Mutex
	resp := initial
	accountInfo := AccountInfoResponse{TotalWalletBalance: "10000", AvailableBalance: "9000"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if strings.Contains(r.URL.Path, "positionRisk") {
			json.NewEncoder(w).Encode(resp)
			return
		}
		json.NewEncoder(w).Encode(accountInfo)
	}))
	t.Cleanup(srv.Close)
	setResp = func(r []PositionRiskEntry) {
		mu.Lock()
		resp = r
		mu.Unlock()
	}

	cfg := &Config{
		Venue: "aster", Name: "aster", AsterRestURL: srv.URL,
		Symbols:      []SymbolConfig{{AsterSymbol: "BTCUSDT", Symbol: "BTC-USDT"}},
		EIP712Domain: EIP712Domain{Name: "AsterSignTransaction", Version: "1", ChainID: 714, VerifyingContract: "0x0000000000000000000000000000000000000000"},
	}
	acct := AccountConfig{UserAddress: "0xUSER", SignerAddress: "0xSIGNER", PrivateKeyHex: "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"}
	exchange, err := newExchangeClient(cfg, acct)
	if err != nil {
		t.Fatalf("newExchangeClient: %v", err)
	}

	rs := newRouteSet()
	rs.set(RouteConfig{RouteID: "r1", Symbol: "BTC-USDT", Venue: "aster"})

	accountCh = make(chan asterAccountUpdateEvent, 4)
	markPriceCh = make(chan asterMarkPriceEvent, 4)
	feeCh = make(chan feeDelta, 4)
	livePrices = map[string]*livePriceState{"BTC-USDT": {}}
	send = make(chan *Envelope, 8)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go runPositionPublisher(ctx, cfg, acct, rs, exchange, accountCh, markPriceCh, feeCh, livePrices, send, &sync.Map{})
	return setResp, accountCh, markPriceCh, feeCh, livePrices, send
}

// recvPositionPayload reads the next envelope off send, skipping any
// interleaved account envelopes — runPositionPublisher now also publishes
// account.<venue>.<account_id> updates on the same channel, which a real
// position-topic subscriber would never see (topic-based routing filters
// them out before this test's direct-channel read would).
func recvPositionPayload(t *testing.T, send chan *Envelope) PositionPayload {
	t.Helper()
	for {
		select {
		case env := <-send:
			if env.Type == TypeAccount {
				continue
			}
			var p PositionPayload
			json.Unmarshal(env.Payload, &p)
			return p
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for a position envelope")
			return PositionPayload{}
		}
	}
}

func TestRunPositionPublisherSeedsFromPositionRiskThenAppliesDeltas(t *testing.T) {
	setResp, accountCh, _, _, _, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "1.0", EntryPrice: "63000", MarkPrice: "63100"},
		{Symbol: "ETHUSDT", PositionAmt: "0"}, // flat — not configured/subscribed anyway
	})

	// Initial REST-seeded snapshot.
	seeded := recvPositionPayload(t, send)
	if seeded.Side != "long" || seeded.Size != 1.0 || seeded.MarkPrice != 63100 {
		t.Errorf("seeded payload = %+v, want long/1.0/mark=63100", seeded)
	}

	// Live delta: position closes (pa="0"). The exchange's own state has
	// also moved on by the time the ACCOUNT_UPDATE-triggered REST refresh
	// lands, mirroring reality.
	setResp([]PositionRiskEntry{{Symbol: "BTCUSDT", PositionAmt: "0"}, {Symbol: "ETHUSDT", PositionAmt: "0"}})
	accountCh <- asterAccountUpdateEvent{
		EventType: "ACCOUNT_UPDATE",
		A: struct {
			Positions []asterPosition `json:"P"`
		}{Positions: []asterPosition{{Symbol: "BTCUSDT", Amount: "0", EntryPrice: "0"}}},
	}

	// Delta-based publish (fast path).
	if p := recvPositionPayload(t, send); p.Side != "flat" {
		t.Errorf("after close (delta), Side = %q, want flat", p.Side)
	}
	// Follow-up REST-refresh publish (liq/margin correction).
	if p := recvPositionPayload(t, send); p.Side != "flat" {
		t.Errorf("after close (REST refresh), Side = %q, want flat", p.Side)
	}

	// Live delta: size changes (not a close) — ACCOUNT_UPDATE never carries
	// markPrice/liqPrice, so the publisher must carry forward the last known
	// values from state rather than zeroing them out.
	setResp([]PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "2.0", EntryPrice: "63200", MarkPrice: "63200", LiquidationPrice: "58000"},
		{Symbol: "ETHUSDT", PositionAmt: "0"},
	})
	accountCh <- asterAccountUpdateEvent{
		EventType: "ACCOUNT_UPDATE",
		A: struct {
			Positions []asterPosition `json:"P"`
		}{Positions: []asterPosition{{Symbol: "BTCUSDT", Amount: "2.0", EntryPrice: "63200"}}},
	}

	if p := recvPositionPayload(t, send); p.Side != "long" || p.Size != 2.0 {
		t.Errorf("resized payload (delta) side/size = %s/%v, want long/2.0", p.Side, p.Size)
	}
	if p := recvPositionPayload(t, send); p.LiqPrice != 58000 {
		t.Errorf("resized payload (REST refresh) LiqPrice = %v, want 58000", p.LiqPrice)
	}
}

// TestRunPositionPublisherMarkPriceTickUpdatesIndependentlyOfDeltas covers a
// live markPrice WS tick updating mark_price (and, since aster now keeps
// account in lockstep with it — see the markPriceCh case's publishAccount
// call — the account envelope too) on its own, with no ACCOUNT_UPDATE
// involved.
func TestRunPositionPublisherMarkPriceTickUpdatesIndependentlyOfDeltas(t *testing.T) {
	_, _, markPriceCh, _, _, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "1.0", EntryPrice: "63000", MarkPrice: "63100"},
	})

	seeded := recvPositionPayload(t, send)
	if seeded.MarkPrice != 63100 {
		t.Fatalf("seeded MarkPrice = %v, want 63100", seeded.MarkPrice)
	}

	markPriceCh <- asterMarkPriceEvent{EventType: "markPriceUpdate", Symbol: "BTCUSDT", MarkPrice: "63999.50"}

	ticked := recvPositionPayload(t, send)
	if ticked.MarkPrice != 63999.50 {
		t.Errorf("ticked MarkPrice = %v, want 63999.50", ticked.MarkPrice)
	}
	if ticked.Side != "long" || ticked.Size != 1.0 {
		t.Errorf("ticked side/size = %s/%v, want long/1.0 unchanged", ticked.Side, ticked.Size)
	}

	// The tick also publishes account (uPnL = (63999.50-63000)*1.0 = 999.5) —
	// account must not visibly lag position on a real tick.
	select {
	case env := <-send:
		if env.Type != TypeAccount {
			t.Fatalf("next envelope type = %q, want %q", env.Type, TypeAccount)
		}
		var p AccountPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			t.Fatalf("unmarshal account payload: %v", err)
		}
		if p.UnrealizedPnL != 999.5 {
			t.Errorf("account UnrealizedPnL = %v, want 999.5", p.UnrealizedPnL)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the account envelope following a markPrice tick")
	}

	select {
	case env := <-send:
		t.Fatalf("unexpected extra envelope after a markPrice-only tick: %s", env.Topic)
	default:
	}
}

// TestRunPositionPublisherMarkPriceTickRecomputesUnrealizedPnL guards
// against unrealized_pnl going stale while mark_price keeps ticking live —
// it must track the new mark price on every tick, not just whatever the
// last trade/REST snapshot reported.
func TestRunPositionPublisherMarkPriceTickRecomputesUnrealizedPnL(t *testing.T) {
	_, _, markPriceCh, _, _, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "2.0", EntryPrice: "63000", MarkPrice: "63000", UnrealizedProfit: "0"},
	})
	seeded := recvPositionPayload(t, send)
	if seeded.UnrealizedPnL != 0 {
		t.Fatalf("seeded UnrealizedPnL = %v, want 0", seeded.UnrealizedPnL)
	}

	markPriceCh <- asterMarkPriceEvent{EventType: "markPriceUpdate", Symbol: "BTCUSDT", MarkPrice: "63500"}
	if p := recvPositionPayload(t, send); p.UnrealizedPnL != 1000 {
		t.Errorf("long 2.0 @ entry 63000, mark ticks to 63500: UnrealizedPnL = %v, want 1000", p.UnrealizedPnL)
	}
}

// TestRunPositionPublisherLiveMarkPriceSurvivesAccountUpdateRestRefresh
// covers the "live WS mark price always wins" rule: once a markPrice tick
// has been seen for a symbol, the REST refresh triggered by a later
// ACCOUNT_UPDATE must not regress mark_price back to its own (older/stale)
// snapshot value.
func TestRunPositionPublisherLiveMarkPriceSurvivesAccountUpdateRestRefresh(t *testing.T) {
	setResp, accountCh, markPriceCh, _, _, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "1.0", EntryPrice: "63000", MarkPrice: "63100"},
	})
	recvPositionPayload(t, send) // initial seed

	markPriceCh <- asterMarkPriceEvent{EventType: "markPriceUpdate", Symbol: "BTCUSDT", MarkPrice: "64500"}
	if p := recvPositionPayload(t, send); p.MarkPrice != 64500 {
		t.Fatalf("live tick MarkPrice = %v, want 64500", p.MarkPrice)
	}

	// The mock's REST response deliberately keeps reporting the old, stale
	// 63100 mark price — the connector must not fall back to it now that a
	// live WS value has been observed.
	setResp([]PositionRiskEntry{{Symbol: "BTCUSDT", PositionAmt: "2.0", EntryPrice: "63200", MarkPrice: "63100", LiquidationPrice: "58000"}})
	accountCh <- asterAccountUpdateEvent{
		EventType: "ACCOUNT_UPDATE",
		A: struct {
			Positions []asterPosition `json:"P"`
		}{Positions: []asterPosition{{Symbol: "BTCUSDT", Amount: "2.0", EntryPrice: "63200"}}},
	}

	if p := recvPositionPayload(t, send); p.MarkPrice != 64500 {
		t.Errorf("delta-publish MarkPrice = %v, want carried-forward 64500 (not zeroed)", p.MarkPrice)
	}
	if p := recvPositionPayload(t, send); p.MarkPrice != 64500 {
		t.Errorf("REST-refresh-publish MarkPrice = %v, want 64500 (live WS value must not regress to stale REST 63100)", p.MarkPrice)
	}
}

// TestRunPositionPublisher_FeeLedgerResetsOnFlatten drives runPositionPublisher
// through open -> feeCh delta -> flatten -> reopen, asserting the real-fee
// ledger accumulates while open and resets to exactly 0 on flatten — using
// aster's per-entry flatten signal (ACCOUNT_UPDATE reporting pa="0" for the
// symbol) rather than the hyperliquid/lighter cross-event lastOpen/curOpen
// diff, since that pattern is documented as actively wrong for aster's delta
// feed (see runPositionPublisher's package doc comment). Each ACCOUNT_UPDATE
// push yields two position envelopes (delta-based, then the REST-refresh
// seedFromPositionRisk always triggers afterward) — setResp is kept in sync
// with each pushed delta so both publishes agree, mirroring
// TestRunPositionPublisherSeedsFromPositionRiskThenAppliesDeltas's pattern.
func TestRunPositionPublisher_FeeLedgerResetsOnFlatten(t *testing.T) {
	setResp, accountCh, _, feeCh, _, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "0"},
	})

	// Initial REST-seeded snapshot — flat, fresh symbol.
	if seeded := recvPositionPayload(t, send); seeded.Fee != 0 {
		t.Fatalf("initial seed Fee = %v, want 0", seeded.Fee)
	}

	// Open long 2 via ACCOUNT_UPDATE delta + matching REST refresh.
	setResp([]PositionRiskEntry{{Symbol: "BTCUSDT", PositionAmt: "2.0", EntryPrice: "63000", MarkPrice: "63100"}})
	accountCh <- asterAccountUpdateEvent{
		EventType: "ACCOUNT_UPDATE",
		A: struct {
			Positions []asterPosition `json:"P"`
		}{Positions: []asterPosition{{Symbol: "BTCUSDT", Amount: "2.0", EntryPrice: "63000"}}},
	}
	if p := recvPositionPayload(t, send); p.Side != "long" || p.Fee != 0 {
		t.Fatalf("delta-publish after open: side/fee = %s/%v, want long/0", p.Side, p.Fee)
	}
	if p := recvPositionPayload(t, send); p.Side != "long" || p.Fee != 0 {
		t.Fatalf("REST-refresh-publish after open: side/fee = %s/%v, want long/0", p.Side, p.Fee)
	}

	// A fee lands on the still-open position via feeCh — a single publish
	// (this case doesn't call seedFromPositionRisk, unlike accountCh).
	feeCh <- feeDelta{symbol: "BTC-USDT", delta: 0.1}
	if p := recvPositionPayload(t, send); p.Fee != 0.1 {
		t.Fatalf("after feeCh delta, Fee = %v, want 0.1", p.Fee)
	}

	// Flattens via ACCOUNT_UPDATE's pa="0" entry — aster's per-entry flatten
	// signal, distinct from a symbol vanishing from the event.
	setResp([]PositionRiskEntry{{Symbol: "BTCUSDT", PositionAmt: "0"}})
	accountCh <- asterAccountUpdateEvent{
		EventType: "ACCOUNT_UPDATE",
		A: struct {
			Positions []asterPosition `json:"P"`
		}{Positions: []asterPosition{{Symbol: "BTCUSDT", Amount: "0", EntryPrice: "0"}}},
	}
	if p := recvPositionPayload(t, send); p.Side != "flat" || p.Fee != 0 {
		t.Fatalf("delta-publish after flatten: side/fee = %s/%v, want flat/0", p.Side, p.Fee)
	}
	if p := recvPositionPayload(t, send); p.Side != "flat" || p.Fee != 0 {
		t.Fatalf("REST-refresh-publish after flatten: side/fee = %s/%v, want flat/0", p.Side, p.Fee)
	}

	// Reopen — no fee yet since the reset.
	setResp([]PositionRiskEntry{{Symbol: "BTCUSDT", PositionAmt: "1.0", EntryPrice: "64000", MarkPrice: "64100"}})
	accountCh <- asterAccountUpdateEvent{
		EventType: "ACCOUNT_UPDATE",
		A: struct {
			Positions []asterPosition `json:"P"`
		}{Positions: []asterPosition{{Symbol: "BTCUSDT", Amount: "1.0", EntryPrice: "64000"}}},
	}
	if p := recvPositionPayload(t, send); p.Fee != 0 {
		t.Fatalf("delta-publish after reopen: Fee = %v, want 0", p.Fee)
	}
	if p := recvPositionPayload(t, send); p.Fee != 0 {
		t.Fatalf("REST-refresh-publish after reopen: Fee = %v, want 0", p.Fee)
	}
}

// recvAccountPayloadWhere reads envelopes off send until it finds a
// TypeAccount one whose parsed payload satisfies pred, skipping everything
// else (position envelopes, and account envelopes that don't match yet —
// e.g. the account is republished on more triggers than just the one under
// test). 3s deadline covers the slowest case exercised here (a real 1s
// liveResync tick plus scheduling slack).
func recvAccountPayloadWhere(t *testing.T, send chan *Envelope, pred func(AccountPayload) bool) AccountPayload {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case env := <-send:
			if env.Type != TypeAccount {
				continue
			}
			var p AccountPayload
			if json.Unmarshal(env.Payload, &p) != nil {
				continue
			}
			if pred(p) {
				return p
			}
		case <-deadline:
			t.Fatal("timed out waiting for a matching account envelope")
			return AccountPayload{}
		}
	}
}

// withMarkPriceFreshness overrides the package-level markPriceFreshness for
// the duration of the calling test, restoring it on cleanup. Must be called
// before newTestPositionPublisher so cleanup ordering (LIFO) stops the
// publisher goroutine first and restores the var only after — moot for
// correctness (the goroutine reads it once into a local at start) but keeps
// the var's mutation scoped strictly to this test's lifetime.
func withMarkPriceFreshness(t *testing.T, d time.Duration) {
	t.Helper()
	orig := markPriceFreshness
	markPriceFreshness = d
	t.Cleanup(func() { markPriceFreshness = orig })
}

func TestResolveLiveMarkPrecedence(t *testing.T) {
	now := time.Now()
	freshness := 5 * time.Second
	freshReal := markSample{price: 100, at: now}
	staleReal := markSample{price: 100, at: now.Add(-10 * time.Second)}
	midOnly := &livePriceState{}
	midOnly.setMid(200, now)
	lastOnly := &livePriceState{}
	lastOnly.setLast(300, now)

	cases := []struct {
		name      string
		real      markSample
		hasReal   bool
		live      *livePriceState
		wantPrice float64
		wantOK    bool
	}{
		{"fresh real beats mid", freshReal, true, midOnly, 100, true},
		{"stale real falls back to mid", staleReal, true, midOnly, 200, true},
		{"stale real, mid=0, falls back to last trade", staleReal, true, lastOnly, 300, true},
		{"stale real, nothing live, stale real still wins", staleReal, true, nil, 100, true},
		{"no real, nothing live, unknown", markSample{}, false, nil, 0, false},
		{"no real, mid known", markSample{}, false, midOnly, 200, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			price, ok := resolveLiveMark(tc.real, tc.hasReal, tc.live, now, freshness)
			if ok != tc.wantOK || price != tc.wantPrice {
				t.Errorf("resolveLiveMark() = (%v, %v), want (%v, %v)", price, ok, tc.wantPrice, tc.wantOK)
			}
		})
	}
}

func TestRecomputeUnrealizedPnL(t *testing.T) {
	cases := []struct {
		name string
		side string
		want float64
	}{
		{"long", "long", 1000},
		{"short", "short", -1000},
		{"flat", "flat", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &PositionPayload{Side: tc.side, EntryPrice: 63000, Size: 2}
			recomputeUnrealizedPnL(p, 63500)
			if p.MarkPrice != 63500 {
				t.Errorf("MarkPrice = %v, want 63500", p.MarkPrice)
			}
			if p.UnrealizedPnL != tc.want {
				t.Errorf("UnrealizedPnL = %v, want %v", p.UnrealizedPnL, tc.want)
			}
		})
	}
}

func TestRefreshMarkPricesSkipsFlatAndUnknownSymbols(t *testing.T) {
	now := time.Now()
	state := map[string]*PositionPayload{
		"FLAT-USDT":    {Symbol: "FLAT-USDT", Side: "flat", EntryPrice: 100, Size: 1, MarkPrice: 50, UnrealizedPnL: 999},
		"UNKNOWN-USDT": {Symbol: "UNKNOWN-USDT", Side: "long", EntryPrice: 100, Size: 1, MarkPrice: 50},
		"OPEN-USDT":    {Symbol: "OPEN-USDT", Side: "long", EntryPrice: 100, Size: 2, MarkPrice: 50},
	}
	realMarks := map[string]markSample{}
	livePrices := map[string]*livePriceState{"OPEN-USDT": {}}
	livePrices["OPEN-USDT"].setMid(150, now)

	refreshMarkPrices(state, realMarks, livePrices, now, 5*time.Second)

	if state["FLAT-USDT"].MarkPrice != 50 || state["FLAT-USDT"].UnrealizedPnL != 999 {
		t.Errorf("flat symbol was modified: %+v", state["FLAT-USDT"])
	}
	if state["UNKNOWN-USDT"].MarkPrice != 50 {
		t.Errorf("symbol with no live price source was modified: %+v", state["UNKNOWN-USDT"])
	}
	if state["OPEN-USDT"].MarkPrice != 150 || state["OPEN-USDT"].UnrealizedPnL != 100 {
		t.Errorf("OPEN-USDT = %+v, want mark=150 uPnL=100 ((150-100)*2)", state["OPEN-USDT"])
	}
}

// TestRunPositionPublisherResyncUsesBookMidWhenNoMarkStream is the direct
// regression test for the "aster account frozen then jumps" symptom on a
// venue/environment where the real markPrice stream never ticks (e.g.
// AsterDex TESTNET) — never sends on markPriceCh at all; the liveResync
// ticker's refreshMarkPrices must pick up the live book mid on its own.
func TestRunPositionPublisherResyncUsesBookMidWhenNoMarkStream(t *testing.T) {
	_, _, _, _, livePrices, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "2.0", EntryPrice: "63000", MarkPrice: "63100", UnrealizedProfit: "0"},
	})

	seeded := recvPositionPayload(t, send)
	if seeded.MarkPrice != 63100 {
		t.Fatalf("seeded MarkPrice = %v, want 63100", seeded.MarkPrice)
	}

	livePrices["BTC-USDT"].setMid(63500, time.Now())

	// Next position publish is the 1s liveResync republish — no markPriceCh
	// tick is ever sent in this test.
	p := recvPositionPayload(t, send)
	if p.MarkPrice != 63500 {
		t.Errorf("resync MarkPrice = %v, want 63500 (book mid)", p.MarkPrice)
	}
	if p.UnrealizedPnL != 1000 {
		t.Errorf("resync UnrealizedPnL = %v, want 1000 ((63500-63000)*2)", p.UnrealizedPnL)
	}

	acct := recvAccountPayloadWhere(t, send, func(a AccountPayload) bool { return a.UnrealizedPnL == 1000 })
	if acct.Equity != 11000 {
		t.Errorf("account Equity = %v, want 11000 (10000 balance + 1000 uPnL)", acct.Equity)
	}
}

// TestRunPositionPublisherFreshRealMarkBeatsBookMid covers mainnet-shaped
// behaviour: once a real markPriceCh tick has been seen, it keeps winning
// over the book-mid proxy while still fresh, even if the mid has since moved.
func TestRunPositionPublisherFreshRealMarkBeatsBookMid(t *testing.T) {
	_, _, markPriceCh, _, livePrices, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "1.0", EntryPrice: "63000", MarkPrice: "63100"},
	})
	recvPositionPayload(t, send) // seed

	markPriceCh <- asterMarkPriceEvent{EventType: "markPriceUpdate", Symbol: "BTCUSDT", MarkPrice: "64500"}
	if p := recvPositionPayload(t, send); p.MarkPrice != 64500 {
		t.Fatalf("real tick MarkPrice = %v, want 64500", p.MarkPrice)
	}

	livePrices["BTC-USDT"].setMid(63500, time.Now())

	p := recvPositionPayload(t, send)
	if p.MarkPrice != 64500 {
		t.Errorf("resync MarkPrice = %v, want 64500 (fresh real tick beats book mid)", p.MarkPrice)
	}
}

// TestRunPositionPublisherStaleRealMarkFallsBackToBookMid shrinks
// markPriceFreshness so a real tick ages out well before the next 1s resync,
// covering the "stream went silent" transition.
func TestRunPositionPublisherStaleRealMarkFallsBackToBookMid(t *testing.T) {
	withMarkPriceFreshness(t, 300*time.Millisecond)
	_, _, markPriceCh, _, livePrices, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "1.0", EntryPrice: "63000", MarkPrice: "63100"},
	})
	recvPositionPayload(t, send) // seed

	markPriceCh <- asterMarkPriceEvent{EventType: "markPriceUpdate", Symbol: "BTCUSDT", MarkPrice: "64500"}
	if p := recvPositionPayload(t, send); p.MarkPrice != 64500 {
		t.Fatalf("real tick MarkPrice = %v, want 64500", p.MarkPrice)
	}

	livePrices["BTC-USDT"].setMid(63500, time.Now())

	// The next (real, ~1s-spaced) resync tick fires well after the shrunk
	// 300ms freshness window, so the book mid must take over.
	p := recvPositionPayload(t, send)
	if p.MarkPrice != 63500 {
		t.Errorf("resync MarkPrice = %v, want 63500 (stale real tick falls back to book mid)", p.MarkPrice)
	}
}

// TestRunPositionPublisherRestRefreshDoesNotRegressPnLWithProxyMark covers
// the applyPositionRiskEntries/accountCh guards added alongside
// refreshMarkPrices: a venue-reported mark/profit that's itself stale (as
// AsterDex TESTNET's premiumIndex is) must not override a live proxy mark.
func TestRunPositionPublisherRestRefreshDoesNotRegressPnLWithProxyMark(t *testing.T) {
	setResp, accountCh, _, _, livePrices, send := newTestPositionPublisher(t, []PositionRiskEntry{
		{Symbol: "BTCUSDT", PositionAmt: "1.0", EntryPrice: "63000", MarkPrice: "63100"},
	})
	recvPositionPayload(t, send) // seed

	livePrices["BTC-USDT"].setMid(63500, time.Now())

	// The venue's own delta/snapshot report a stale mark (63100) and zero
	// profit, but a live book mid is known — it must win on both the delta
	// and the REST-refresh publishes.
	setResp([]PositionRiskEntry{{Symbol: "BTCUSDT", PositionAmt: "2.0", EntryPrice: "63200", MarkPrice: "63100", UnrealizedProfit: "0"}})
	accountCh <- asterAccountUpdateEvent{
		EventType: "ACCOUNT_UPDATE",
		A: struct {
			Positions []asterPosition `json:"P"`
		}{Positions: []asterPosition{{Symbol: "BTCUSDT", Amount: "2.0", EntryPrice: "63200", UnrealizedPnL: "0"}}},
	}

	if p := recvPositionPayload(t, send); p.MarkPrice != 63500 || p.UnrealizedPnL != 600 {
		t.Errorf("delta-publish mark/uPnL = %v/%v, want 63500/600", p.MarkPrice, p.UnrealizedPnL)
	}
	if p := recvPositionPayload(t, send); p.MarkPrice != 63500 || p.UnrealizedPnL != 600 {
		t.Errorf("REST-refresh-publish mark/uPnL = %v/%v, want 63500/600 ((63500-63200)*2)", p.MarkPrice, p.UnrealizedPnL)
	}
}
