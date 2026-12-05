package main

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// exchangeClient talks to the AsterDex Futures V3 REST API for one account.
type exchangeClient struct {
	cfg  *Config
	acct AccountConfig
	priv *ecdsa.PrivateKey
	http *http.Client
}

func newExchangeClient(cfg *Config, acct AccountConfig) (*exchangeClient, error) {
	priv, err := keyFromHex(acct.PrivateKeyHex)
	if err != nil {
		return nil, fmt.Errorf("aster: account %s: %w", acct.AccountID, err)
	}
	return &exchangeClient{
		cfg:  cfg,
		acct: acct,
		priv: priv,
		http: &http.Client{Timeout: 10 * time.Second},
	}, nil
}

// apiError formats a non-2xx AsterDex response, preferring its structured
// {code,msg} body when present.
func apiError(method, path string, status int, body []byte) error {
	var apiErr ErrorResponse
	if json.Unmarshal(body, &apiErr) == nil && apiErr.Msg != "" {
		return fmt.Errorf("aster: %s %s: %d %s (code %d)", method, path, status, apiErr.Msg, apiErr.Code)
	}
	return fmt.Errorf("aster: %s %s: status %d: %s", method, path, status, string(body))
}

// doSigned issues an EIP-712-signed request to path with the given ordered
// params, decoding the JSON response into out (if non-nil). GET/DELETE send
// params as a query string; POST/PUT send them as a form-urlencoded body —
// matching the official demo's request shape per method.
func (c *exchangeClient) doSigned(ctx context.Context, method, path string, params []kv, out any) error {
	signed, err := signParams(params, c.acct, c.priv, c.cfg.EIP712Domain)
	if err != nil {
		return fmt.Errorf("aster: sign %s %s: %w", method, path, err)
	}
	qs := buildQueryString(signed)

	url := c.cfg.AsterRestURL + path
	var req *http.Request
	switch method {
	case http.MethodGet, http.MethodDelete:
		req, err = http.NewRequestWithContext(ctx, method, url+"?"+qs, nil)
	default:
		req, err = http.NewRequestWithContext(ctx, method, url, strings.NewReader(qs))
		if err == nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
	}
	if err != nil {
		return fmt.Errorf("aster: build request %s %s: %w", method, path, err)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("aster: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("aster: %s %s: read body: %w", method, path, err)
	}
	if resp.StatusCode >= 400 {
		return apiError(method, path, resp.StatusCode, body)
	}
	if out != nil {
		if err := json.Unmarshal(body, out); err != nil {
			return fmt.Errorf("aster: %s %s: decode response: %w", method, path, err)
		}
	}
	return nil
}

// fetchExchangeInfo fetches symbol trading rules. This endpoint is public
// (security type NONE) and needs no signature.
func fetchExchangeInfo(ctx context.Context, restURL string) (*ExchangeInfoResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, restURL+"/fapi/v3/exchangeInfo", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("aster: exchangeInfo: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("aster: exchangeInfo: read body: %w", err)
	}
	if resp.StatusCode >= 400 {
		return nil, apiError(http.MethodGet, "/fapi/v3/exchangeInfo", resp.StatusCode, body)
	}
	var out ExchangeInfoResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("aster: exchangeInfo: decode response: %w", err)
	}
	return &out, nil
}

// symbolPrecision looks up the rounding rules for symbol within an
// ExchangeInfoResponse.
func symbolPrecision(info *ExchangeInfoResponse, symbol string) (SymbolPrecision, bool) {
	for _, s := range info.Symbols {
		if s.Symbol != symbol {
			continue
		}
		sp := SymbolPrecision{
			PricePrecision:    s.PricePrecision,
			QuantityPrecision: s.QuantityPrecision,
		}
		for _, f := range s.Filters {
			switch f.FilterType {
			case "PRICE_FILTER":
				sp.TickSize, _ = strconv.ParseFloat(f.TickSize, 64)
			case "LOT_SIZE":
				sp.StepSize, _ = strconv.ParseFloat(f.StepSize, 64)
			}
		}
		return sp, true
	}
	return SymbolPrecision{}, false
}

// formatPrice/formatQty round a value to the symbol's declared decimal
// precision (the primary correctness contract with the API — a request with
// the wrong decimal count is rejected with a "precision" error).
func formatPrice(price float64, sp SymbolPrecision) string {
	return strconv.FormatFloat(price, 'f', sp.PricePrecision, 64)
}

func formatQty(qty float64, sp SymbolPrecision) string {
	return strconv.FormatFloat(qty, 'f', sp.QuantityPrecision, 64)
}

// setPositionModeOneWay forces the account into one-way position mode
// (positionSide=BOTH on every order). Quantbook's PositionPayload only models a
// single side per symbol per route, so every aster account must run one-way.
// Callers should log-and-continue rather than fail startup on error, since
// Binance-family APIs commonly reject this call as a no-op when the account
// is already in the requested mode.
func (c *exchangeClient) setPositionModeOneWay(ctx context.Context) error {
	params := []kv{{"dualSidePosition", "false"}}
	return c.doSigned(ctx, http.MethodPost, "/fapi/v3/positionSide/dual", params, nil)
}

// placeOrder submits a new LIMIT or MARKET order. price is ignored for
// MARKET orders (pass "").
func (c *exchangeClient) placeOrder(ctx context.Context, symbol, side, orderType, quantity, price, timeInForce, clientOrderID string, reduceOnly bool) (*OrderResponse, error) {
	params := []kv{
		{"symbol", symbol},
		{"side", side},
		{"type", orderType},
		{"quantity", quantity},
	}
	if price != "" {
		params = append(params, kv{"price", price})
	}
	if timeInForce != "" {
		params = append(params, kv{"timeInForce", timeInForce})
	}
	if reduceOnly {
		params = append(params, kv{"reduceOnly", "true"})
	}
	if clientOrderID != "" {
		params = append(params, kv{"newClientOrderId", clientOrderID})
	}
	var out OrderResponse
	if err := c.doSigned(ctx, http.MethodPost, "/fapi/v3/order", params, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// orderRef identifies an order by exchange orderId (preferred) or by the
// client order id it was placed with.
type orderRef struct {
	Symbol        string
	OrderID       int64
	ClientOrderID string
}

func (r orderRef) params() []kv {
	params := []kv{{"symbol", r.Symbol}}
	if r.OrderID != 0 {
		return append(params, kv{"orderId", strconv.FormatInt(r.OrderID, 10)})
	}
	return append(params, kv{"origClientOrderId", r.ClientOrderID})
}

// cancelOrder cancels an existing order.
func (c *exchangeClient) cancelOrder(ctx context.Context, ref orderRef) (*OrderResponse, error) {
	var out OrderResponse
	if err := c.doSigned(ctx, http.MethodDelete, "/fapi/v3/order", ref.params(), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// queryOrder fetches the current state of an order.
func (c *exchangeClient) queryOrder(ctx context.Context, ref orderRef) (*OrderResponse, error) {
	var out OrderResponse
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v3/order", ref.params(), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// fetchOpenOrders returns every currently-open order (NEW or PARTIALLY_FILLED
// — AsterDex's openOrders endpoint only ever returns orders in those two
// states, same as the Binance-Futures API family it mirrors) for symbol on
// this account. Response shape confirmed against
// data/aster-api-demo/futures-v3-demo/28_openOrders.js (GET /fapi/v3/openOrders,
// same EIP-712 signing as every other endpoint here) — each entry has the
// identical field set as the single-order GET /fapi/v3/order response
// (queryOrder), just wrapped in an array, so OrderResponse is reused as-is.
func (c *exchangeClient) fetchOpenOrders(ctx context.Context, symbol string) ([]OrderResponse, error) {
	var out []OrderResponse
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v3/openOrders", []kv{{"symbol", symbol}}, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// createListenKey starts a new user-data-stream listen key (valid 60 minutes).
func (c *exchangeClient) createListenKey(ctx context.Context) (string, error) {
	var out ListenKeyResponse
	if err := c.doSigned(ctx, http.MethodPost, "/fapi/v3/listenKey", nil, &out); err != nil {
		return "", err
	}
	return out.ListenKey, nil
}

// keepAliveListenKey extends a listen key's validity by another 60 minutes.
func (c *exchangeClient) keepAliveListenKey(ctx context.Context, listenKey string) error {
	params := []kv{{"listenKey", listenKey}}
	return c.doSigned(ctx, http.MethodPut, "/fapi/v3/listenKey", params, nil)
}

// closeListenKey invalidates a listen key and closes its stream.
func (c *exchangeClient) closeListenKey(ctx context.Context, listenKey string) error {
	params := []kv{{"listenKey", listenKey}}
	return c.doSigned(ctx, http.MethodDelete, "/fapi/v3/listenKey", params, nil)
}

// fetchAccountInfo returns account-level equity/balance/margin totals. Used
// to seed and periodically refresh AccountPayload — see the note on
// runPositionPublisher in positions.go.
func (c *exchangeClient) fetchAccountInfo(ctx context.Context) (*AccountInfoResponse, error) {
	var out AccountInfoResponse
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v3/account", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// fetchPositionRisk returns the current position for every symbol on the
// account (including flat ones, with positionAmt "0"). Used to seed initial
// position state at startup — see the comment on runPositionPublisher in
// positions.go for why ACCOUNT_UPDATE alone can't do that.
func (c *exchangeClient) fetchPositionRisk(ctx context.Context) ([]PositionRiskEntry, error) {
	var out []PositionRiskEntry
	if err := c.doSigned(ctx, http.MethodGet, "/fapi/v3/positionRisk", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}
