package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/gorilla/websocket"
)

const (
	listenKeyKeepAliveInterval = 30 * time.Minute
	// asterUserDataReadTimeout must comfortably exceed AsterDex's own
	// keepalive ping interval on this stream (Binance-Futures-compatible:
	// server pings roughly every 3 minutes) — unlike the market-data WS
	// (aster_ws.go), which always has a depth/trade/markPrice tick at least
	// once a second, this stream is legitimately silent for long stretches
	// between real account/order events, with only the server's own pings in
	// between. 60s was shorter than that ping interval, so this connection
	// was being torn down and redialed roughly every minute even when
	// perfectly healthy — see connect's PingHandler for the other half of
	// the fix (renewing the deadline as pings actually arrive).
	asterUserDataReadTimeout = 5 * time.Minute
)

// asterOrderTradeUpdate is the "o" object of an ORDER_TRADE_UPDATE event.
// Field letters match the standard Binance-Futures-compatible schema (see
// TASKS.md phase 5 note: AsterDex's docs confirmed every field name/letter
// here, but a real fill was never captured live — this is our one
// not-empirically-verified assumption pending phase 7's live order test).
type asterOrderTradeUpdate struct {
	Symbol        string `json:"s"`
	ClientOrderID string `json:"c"`
	Side          string `json:"S"`
	OrderType     string `json:"o"`
	TimeInForce   string `json:"f"`
	OrigQty       string `json:"q"`
	Price         string `json:"p"`
	AvgPrice      string `json:"ap"`
	ExecutionType string `json:"x"`
	OrderStatus   string `json:"X"`
	OrderID       int64  `json:"i"`
	LastFilledQty string `json:"l"`
	FilledQty     string `json:"z"` // cumulative filled quantity
	LastFilledPx  string `json:"L"`
	TradeTime     int64  `json:"T"`
	// Commission/CommissionAsset are only present when ExecutionType is
	// "TRADE" (Binance-Futures-compatible convention "n"/"N") — inferred by
	// analogy to the rest of this struct, same not-yet-empirically-verified
	// caveat as above; confirm against a live fill.
	Commission      string `json:"n"`
	CommissionAsset string `json:"N"`
}

type asterOrderTradeUpdateEvent struct {
	EventType string                `json:"e"`
	EventTime int64                 `json:"E"`
	Order     asterOrderTradeUpdate `json:"o"`
}

// asterPosition is one entry of an ACCOUNT_UPDATE event's "a.P" array.
// Unlike hyperliquid's clearinghouseState/lighter's account_all, this is a
// delta, not a full snapshot: only positions that changed appear in a given
// event, and a position that closes shows up here with Amount="0" rather
// than simply disappearing — see the note on runPositionPublisher in
// positions.go for why that means no cross-event "closed" diffing is needed.
type asterPosition struct {
	Symbol        string `json:"s"`
	Amount        string `json:"pa"`
	EntryPrice    string `json:"ep"`
	UnrealizedPnL string `json:"up"`
	PositionSide  string `json:"ps"`
}

type asterAccountUpdateEvent struct {
	EventType string `json:"e"`
	EventTime int64  `json:"E"`
	A         struct {
		Positions []asterPosition `json:"P"`
	} `json:"a"`
}

// userDataConn manages one AsterDex user-data-stream WebSocket connection —
// one per account, since a listenKey is itself account-scoped. Handles
// automatic listenKey creation, keepalive, and reconnect (with a fresh key)
// on any failure, including a server-pushed listenKeyExpired event.
type userDataConn struct {
	cfg         *Config
	accountID   string
	exchange    *exchangeClient
	orderCh     chan<- asterOrderTradeUpdate
	accountCh   chan<- asterAccountUpdateEvent
	venueStatus *asterVenueStatus
}

func newUserDataConn(cfg *Config, accountID string, exchange *exchangeClient, orderCh chan<- asterOrderTradeUpdate, accountCh chan<- asterAccountUpdateEvent, venueStatus *asterVenueStatus) *userDataConn {
	return &userDataConn{cfg: cfg, accountID: accountID, exchange: exchange, orderCh: orderCh, accountCh: accountCh, venueStatus: venueStatus}
}

// run is the reconnect loop. Blocks until ctx is cancelled.
func (u *userDataConn) run(ctx context.Context) {
	backoff := u.cfg.ReconnectBaseMs
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		if err := u.connect(ctx); err != nil && ctx.Err() == nil {
			log.Printf("aster_userdata: %v — reconnecting in %dms", err, backoff)
			u.venueStatus.setUser(ctx, u.accountID, false)
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > 10*time.Second {
			backoff = u.cfg.ReconnectBaseMs
		}
		ms := int(float64(backoff) * (0.9 + 0.2*rand.Float64()))
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-ctx.Done():
			return
		}
		if backoff*2 < u.cfg.ReconnectMaxMs {
			backoff *= 2
		} else {
			backoff = u.cfg.ReconnectMaxMs
		}
	}
}

// connect creates a fresh listenKey, dials its stream, starts the keepalive
// goroutine, and reads until ctx is cancelled or an error occurs (including a
// forced close on listenKeyExpired, which causes run's outer loop to
// reconnect with a brand new key).
func (u *userDataConn) connect(ctx context.Context) error {
	listenKey, err := u.exchange.createListenKey(ctx)
	if err != nil {
		return fmt.Errorf("create listen key: %w", err)
	}

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, u.cfg.AsterWSURL+"/ws/"+listenKey, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	// gorilla's default ping handler replies with a pong but never renews
	// our read deadline, so a ping arriving mid-idle-stretch wouldn't stop
	// asterUserDataReadTimeout from lapsing anyway. Renewing it here is what
	// actually keeps a quiet-but-healthy connection alive.
	conn.SetPingHandler(func(appData string) error {
		if err := conn.SetReadDeadline(time.Now().Add(asterUserDataReadTimeout)); err != nil {
			return err
		}
		err := conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(5*time.Second))
		if err == websocket.ErrCloseSent {
			return nil
		}
		return err
	})

	keyPrefixLen := 8
	if len(listenKey) < keyPrefixLen {
		keyPrefixLen = len(listenKey)
	}
	log.Printf("aster_userdata: connected listen_key=%s...", listenKey[:keyPrefixLen])
	u.venueStatus.setUser(ctx, u.accountID, true)

	keepAliveCtx, cancelKeepAlive := context.WithCancel(ctx)
	defer cancelKeepAlive()
	go u.keepAliveLoop(keepAliveCtx, listenKey)

	go func() { <-ctx.Done(); conn.Close() }()

	return u.readPump(ctx, conn)
}

func (u *userDataConn) keepAliveLoop(ctx context.Context, listenKey string) {
	ticker := time.NewTicker(listenKeyKeepAliveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := u.exchange.keepAliveListenKey(ctx, listenKey); err != nil {
				log.Printf("aster_userdata: keepalive: %v", err)
			}
		}
	}
}

func (u *userDataConn) readPump(ctx context.Context, conn *websocket.Conn) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := conn.SetReadDeadline(time.Now().Add(asterUserDataReadTimeout)); err != nil {
			return fmt.Errorf("set deadline: %w", err)
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read: %w", err)
		}
		if u.dispatch(ctx, data) {
			// listenKeyExpired: force-close so run()'s outer loop reconnects
			// with a fresh listenKey instead of retrying the dead one.
			return fmt.Errorf("listenKeyExpired")
		}
	}
}

// dispatch decodes one frame and routes it. It returns true when the caller
// should tear down the connection and reconnect (listenKeyExpired).
func (u *userDataConn) dispatch(ctx context.Context, data []byte) (expired bool) {
	// probe declares a field for "E" alongside "e" to avoid encoding/json's
	// case-insensitive fallback matching colliding the numeric event-time
	// field onto the event-type string field (see aster_ws.go's dispatch for
	// the same fix, discovered the hard way in phase 4).
	var probe struct {
		EventType string `json:"e"`
		EventTime int64  `json:"E"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return false
	}
	switch probe.EventType {
	case "ORDER_TRADE_UPDATE":
		var ev asterOrderTradeUpdateEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			log.Printf("aster_userdata: ORDER_TRADE_UPDATE parse: %v", err)
			return false
		}
		select {
		case u.orderCh <- ev.Order:
		case <-ctx.Done():
		}
		return false

	case "ACCOUNT_UPDATE":
		var ev asterAccountUpdateEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			log.Printf("aster_userdata: ACCOUNT_UPDATE parse: %v", err)
			return false
		}
		select {
		case u.accountCh <- ev:
		case <-ctx.Done():
		}
		return false

	case "listenKeyExpired":
		return true

	default:
		// MARGIN_CALL, ACCOUNT_CONFIG_UPDATE, announcements — not consumed.
		return false
	}
}
