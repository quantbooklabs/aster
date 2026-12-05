package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestRouteSet(t *testing.T) {
	rs := newRouteSet()
	if len(rs.snapshot()) != 0 {
		t.Fatal("new routeSet should be empty")
	}

	rs.set(RouteConfig{RouteID: "r1", Symbol: "BTC-USDT", Venue: "aster"})
	rs.set(RouteConfig{RouteID: "r2", Symbol: "ETH-USDT", Venue: "aster"})
	if len(rs.snapshot()) != 2 {
		t.Fatalf("snapshot len = %d, want 2", len(rs.snapshot()))
	}

	rs.set(RouteConfig{RouteID: "r1", Symbol: "BTC-USDT", Venue: "aster", TickSize: 0.5})
	snap := rs.snapshot()
	if len(snap) != 2 {
		t.Fatalf("set with existing route_id should replace, not add: len = %d", len(snap))
	}

	rs.delete("r1")
	snap = rs.snapshot()
	if len(snap) != 1 || snap[0].RouteID != "r2" {
		t.Fatalf("after delete(r1), snapshot = %+v, want only r2", snap)
	}
}

func TestQuantbookHTTPBase(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"ws://localhost:8080/ws", "http://localhost:8080"},
		{"wss://quantbook.example.com/ws", "https://quantbook.example.com"},
		{"ws://localhost:8080/ws?foo=bar", "http://localhost:8080"},
	}
	for _, tc := range cases {
		if got := quantbookHTTPBase(tc.in); got != tc.want {
			t.Errorf("quantbookHTTPBase(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestResolvedAccountID(t *testing.T) {
	if got := resolvedAccountID(AccountConfig{AccountID: "acct-7"}); got != "acct-7" {
		t.Errorf("got %q, want %q", got, "acct-7")
	}
	if got := resolvedAccountID(AccountConfig{}); got != "account-1" {
		t.Errorf("got %q, want default %q", got, "account-1")
	}
}

func TestBuildAccountPayload(t *testing.T) {
	cfg := &Config{Venue: "aster", SlippagePct: 3.0, BookDepth: 20}
	acct := AccountConfig{AccountID: "acct-1", UserAddress: "0xUSER"}
	info := &AccountInfoResponse{
		TotalWalletBalance: "10000", TotalMarginBalance: "10432.18", AvailableBalance: "8327.68",
	}
	state := map[string]*PositionPayload{
		"BTC-USDT": {UnrealizedPnL: 675.0},
		"ETH-USDT": {UnrealizedPnL: -25.5},
	}

	p := buildAccountPayload(cfg, acct, info, state)

	if p.AccountID != "acct-1" || p.Venue != "aster" || p.Wallet != "0xUSER" {
		t.Errorf("identity fields: %+v", p)
	}
	if p.SlippagePct != 3.0 || p.BookDepth != 20 {
		t.Errorf("static config fields: %+v", p)
	}
	if p.Equity != 10649.5 {
		t.Errorf("equity = %v, want 10649.5 (balance + live unrealized_pnl, not info.TotalMarginBalance)", p.Equity)
	}
	if p.Balance != 10000 {
		t.Errorf("balance = %v, want 10000", p.Balance)
	}
	if p.AvailableBalance != 8327.68 {
		t.Errorf("available_balance = %v, want 8327.68", p.AvailableBalance)
	}
	if p.UnrealizedPnL != 649.5 {
		t.Errorf("unrealized_pnl = %v, want 649.5 (summed from state)", p.UnrealizedPnL)
	}
}

func TestBuildAccountPayload_NilInfoLeavesDynamicFieldsZero(t *testing.T) {
	cfg := &Config{Venue: "aster"}
	p := buildAccountPayload(cfg, AccountConfig{}, nil, nil)
	if p.AccountID != "account-1" {
		t.Errorf("account_id = %q, want default %q", p.AccountID, "account-1")
	}
	if p.Equity != 0 || p.Balance != 0 || p.AvailableBalance != 0 {
		t.Errorf("dynamic fields should stay zero when info is nil: %+v", p)
	}
}

func TestPublishAccount(t *testing.T) {
	cfg := &Config{Venue: "aster", Name: "aster-test"}
	acct := AccountConfig{AccountID: "acct-1"}
	send := make(chan *Envelope, 1)

	publishAccount(context.Background(), cfg, acct, nil, nil, false, send)

	select {
	case env := <-send:
		if env.Type != TypeAccount {
			t.Errorf("type = %q, want %q", env.Type, TypeAccount)
		}
		if env.Topic != "account.aster.acct-1" {
			t.Errorf("topic = %q, want %q", env.Topic, "account.aster.acct-1")
		}
		var p AccountPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if p.AccountID != "acct-1" {
			t.Errorf("payload.account_id = %q, want %q", p.AccountID, "acct-1")
		}
	default:
		t.Fatal("expected an envelope on send")
	}
}

func TestPublishAccount_DurableOnlyWhenRequested(t *testing.T) {
	cfg := &Config{Venue: "aster", AccountTTLSeconds: 2592000}
	acct := AccountConfig{AccountID: "acct-1"}
	send := make(chan *Envelope, 1)

	publishAccount(context.Background(), cfg, acct, nil, nil, false, send)
	if env := <-send; env.Durable || env.TTL != 0 {
		t.Errorf("non-heartbeat publish: durable=%v ttl=%v, want false/0", env.Durable, env.TTL)
	}

	publishAccount(context.Background(), cfg, acct, nil, nil, true, send)
	env := <-send
	if !env.Durable || env.TTL != cfg.AccountTTLSeconds {
		t.Errorf("heartbeat publish: durable=%v ttl=%v, want true/%v", env.Durable, env.TTL, cfg.AccountTTLSeconds)
	}
}

func TestBuildAccountPayload_PositionsOpenOnly(t *testing.T) {
	cfg := &Config{Venue: "aster"}
	state := map[string]*PositionPayload{
		"BTC-USDT": {Symbol: "BTC-USDT", Side: "long", Size: 1.5, UnrealizedPnL: 100},
		"ETH-USDT": {Symbol: "ETH-USDT", Side: "flat"},
	}
	p := buildAccountPayload(cfg, AccountConfig{}, nil, state)
	if len(p.Positions) != 1 {
		t.Fatalf("len(positions) = %d, want 1 (flat entries filtered)", len(p.Positions))
	}
	if p.Positions[0].Symbol != "BTC-USDT" || p.Positions[0].Side != "long" {
		t.Errorf("positions[0] = %+v, want BTC-USDT long", p.Positions[0])
	}
}

func TestPublishAccount_BlocksUntilSpaceOrCancel(t *testing.T) {
	cfg := &Config{Venue: "aster"}
	send := make(chan *Envelope) // unbuffered, no reader

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})
	go func() {
		publishAccount(ctx, cfg, AccountConfig{}, nil, nil, false, send)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("publishAccount should return promptly once ctx is cancelled")
	}
}
