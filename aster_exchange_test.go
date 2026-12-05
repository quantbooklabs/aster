package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func testClient(t *testing.T, srvURL string) *exchangeClient {
	t.Helper()
	cfg := &Config{
		AsterRestURL: srvURL,
		EIP712Domain: EIP712Domain{
			Name:              "AsterSignTransaction",
			Version:           "1",
			ChainID:           714,
			VerifyingContract: "0x0000000000000000000000000000000000000000",
		},
	}
	acct := AccountConfig{
		UserAddress:   "0xUSER",
		SignerAddress: "0xSIGNER",
		PrivateKeyHex: "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
	}
	c, err := newExchangeClient(cfg, acct)
	if err != nil {
		t.Fatalf("newExchangeClient: %v", err)
	}
	return c
}

func TestPlaceOrderSendsSignedFormBody(t *testing.T) {
	var gotMethod, gotPath, gotContentType, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotContentType = r.Header.Get("Content-Type")
		body := make([]byte, r.ContentLength)
		r.Body.Read(body)
		gotBody = string(body)
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "NEW"})
	}))
	defer srv.Close()

	c := testClient(t, srv.URL)
	out, err := c.placeOrder(context.Background(), "BTCUSDT", "BUY", "LIMIT", "1", "380", "GTC", "cid-1", false)
	if err != nil {
		t.Fatalf("placeOrder: %v", err)
	}
	if out.OrderID != 42 || out.Status != "NEW" {
		t.Errorf("placeOrder response = %+v, want OrderID=42 Status=NEW", out)
	}

	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/fapi/v3/order" {
		t.Errorf("path = %q, want /fapi/v3/order", gotPath)
	}
	if gotContentType != "application/x-www-form-urlencoded" {
		t.Errorf("Content-Type = %q, want application/x-www-form-urlencoded", gotContentType)
	}
	// Params must appear in the order they were built, and include the
	// trailing nonce/user/signer/signature added by signing.
	for _, want := range []string{
		"symbol=BTCUSDT", "side=BUY", "type=LIMIT", "quantity=1", "price=380",
		"timeInForce=GTC", "newClientOrderId=cid-1",
	} {
		if !strings.Contains(gotBody, want) {
			t.Errorf("body %q missing %q", gotBody, want)
		}
	}
	if !strings.Contains(gotBody, "&signature=0x") {
		t.Errorf("body %q missing trailing signature param", gotBody)
	}
	// Order-sensitive: quantity must come before price/timeInForce, matching
	// the call's param-building order.
	if strings.Index(gotBody, "quantity=1") > strings.Index(gotBody, "price=380") {
		t.Errorf("body %q: quantity should precede price", gotBody)
	}
}

func TestCancelOrderByOrderID(t *testing.T) {
	var gotMethod, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotQuery = r.URL.RawQuery
		json.NewEncoder(w).Encode(OrderResponse{OrderID: 42, Status: "CANCELED"})
	}))
	defer srv.Close()

	c := testClient(t, srv.URL)
	out, err := c.cancelOrder(context.Background(), orderRef{Symbol: "BTCUSDT", OrderID: 42})
	if err != nil {
		t.Fatalf("cancelOrder: %v", err)
	}
	if out.Status != "CANCELED" {
		t.Errorf("Status = %q, want CANCELED", out.Status)
	}
	if gotMethod != http.MethodDelete {
		t.Errorf("method = %q, want DELETE", gotMethod)
	}
	if !strings.Contains(gotQuery, "orderId=42") {
		t.Errorf("query %q missing orderId=42", gotQuery)
	}
}

func TestCancelOrderByClientOrderID(t *testing.T) {
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		json.NewEncoder(w).Encode(OrderResponse{Status: "CANCELED"})
	}))
	defer srv.Close()

	c := testClient(t, srv.URL)
	_, err := c.cancelOrder(context.Background(), orderRef{Symbol: "BTCUSDT", ClientOrderID: "cid-1"})
	if err != nil {
		t.Fatalf("cancelOrder: %v", err)
	}
	if !strings.Contains(gotQuery, "origClientOrderId=cid-1") {
		t.Errorf("query %q missing origClientOrderId=cid-1", gotQuery)
	}
	if strings.Contains(gotQuery, "orderId=") {
		t.Errorf("query %q should not include orderId when using client id", gotQuery)
	}
}

// TestFetchOpenOrdersParsesArrayAndClientOrderID guards the field this
// cycle's reconciliation (reconcile.go) depends on to correlate a venue
// order back to a Quantbook order_id — the bulk openOrders response is an array
// of the same shape as the single-order GET /fapi/v3/order response
// (OrderResponse), per data/aster-api-demo/futures-v3-demo/28_openOrders.js.
func TestFetchOpenOrdersParsesArrayAndClientOrderID(t *testing.T) {
	var gotMethod, gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		json.NewEncoder(w).Encode([]OrderResponse{
			{OrderID: 42, ClientOrderID: "cid-1", Symbol: "BTCUSDT", Status: "NEW", ExecutedQty: "0"},
			{OrderID: 43, ClientOrderID: "cid-2", Symbol: "BTCUSDT", Status: "PARTIALLY_FILLED", ExecutedQty: "4"},
		})
	}))
	defer srv.Close()

	c := testClient(t, srv.URL)
	orders, err := c.fetchOpenOrders(context.Background(), "BTCUSDT")
	if err != nil {
		t.Fatalf("fetchOpenOrders: %v", err)
	}
	if len(orders) != 2 {
		t.Fatalf("len(orders) = %d, want 2", len(orders))
	}
	if orders[0].ClientOrderID != "cid-1" || orders[0].OrderID != 42 {
		t.Errorf("orders[0] = %+v, want order_id=42 client_order_id=cid-1", orders[0])
	}
	if orders[1].Status != "PARTIALLY_FILLED" {
		t.Errorf("orders[1].Status = %q, want PARTIALLY_FILLED", orders[1].Status)
	}
	if gotMethod != http.MethodGet {
		t.Errorf("method = %q, want GET", gotMethod)
	}
	if gotPath != "/fapi/v3/openOrders" {
		t.Errorf("path = %q, want /fapi/v3/openOrders", gotPath)
	}
	if !strings.Contains(gotQuery, "symbol=BTCUSDT") {
		t.Errorf("query %q missing symbol=BTCUSDT", gotQuery)
	}
}

func TestDoSignedReturnsAPIErrorOnNon2xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(ErrorResponse{Code: -1022, Msg: "Signature for this request is not valid"})
	}))
	defer srv.Close()

	c := testClient(t, srv.URL)
	_, err := c.placeOrder(context.Background(), "BTCUSDT", "BUY", "LIMIT", "1", "380", "GTC", "", false)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "Signature for this request is not valid") {
		t.Errorf("error = %v, want it to contain the API error message", err)
	}
	if !strings.Contains(err.Error(), "-1022") {
		t.Errorf("error = %v, want it to contain the error code", err)
	}
}

func TestFetchExchangeInfoIsUnsigned(t *testing.T) {
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		json.NewEncoder(w).Encode(ExchangeInfoResponse{
			Symbols: []ExchangeSymbol{{
				Symbol:            "BTCUSDT",
				PricePrecision:    1,
				QuantityPrecision: 3,
				Filters: []SymbolFilter{
					{FilterType: "PRICE_FILTER", TickSize: "0.1"},
					{FilterType: "LOT_SIZE", StepSize: "0.001"},
				},
			}},
		})
	}))
	defer srv.Close()

	info, err := fetchExchangeInfo(context.Background(), srv.URL)
	if err != nil {
		t.Fatalf("fetchExchangeInfo: %v", err)
	}
	if gotQuery != "" {
		t.Errorf("exchangeInfo should be unsigned (no query params), got %q", gotQuery)
	}
	sp, ok := symbolPrecision(info, "BTCUSDT")
	if !ok {
		t.Fatal("symbolPrecision(BTCUSDT) not found")
	}
	if sp.TickSize != 0.1 || sp.StepSize != 0.001 || sp.PricePrecision != 1 || sp.QuantityPrecision != 3 {
		t.Errorf("symbolPrecision = %+v, want TickSize=0.1 StepSize=0.001 PricePrecision=1 QuantityPrecision=3", sp)
	}
	if _, ok := symbolPrecision(info, "ETHUSDT"); ok {
		t.Error("symbolPrecision(ETHUSDT) should not be found")
	}
}

func TestListenKeyLifecycle(t *testing.T) {
	var gotMethods []string
	var gotPaths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethods = append(gotMethods, r.Method)
		gotPaths = append(gotPaths, r.URL.Path)
		switch r.Method {
		case http.MethodPost:
			json.NewEncoder(w).Encode(ListenKeyResponse{ListenKey: "lk-123"})
		default:
			w.Write([]byte("{}"))
		}
	}))
	defer srv.Close()

	c := testClient(t, srv.URL)
	ctx := context.Background()

	lk, err := c.createListenKey(ctx)
	if err != nil {
		t.Fatalf("createListenKey: %v", err)
	}
	if lk != "lk-123" {
		t.Errorf("listenKey = %q, want lk-123", lk)
	}
	if err := c.keepAliveListenKey(ctx, lk); err != nil {
		t.Fatalf("keepAliveListenKey: %v", err)
	}
	if err := c.closeListenKey(ctx, lk); err != nil {
		t.Fatalf("closeListenKey: %v", err)
	}

	wantMethods := []string{http.MethodPost, http.MethodPut, http.MethodDelete}
	if len(gotMethods) != len(wantMethods) {
		t.Fatalf("methods = %v, want %v", gotMethods, wantMethods)
	}
	for i, m := range wantMethods {
		if gotMethods[i] != m {
			t.Errorf("call %d method = %q, want %q", i, gotMethods[i], m)
		}
		if gotPaths[i] != "/fapi/v3/listenKey" {
			t.Errorf("call %d path = %q, want /fapi/v3/listenKey", i, gotPaths[i])
		}
	}
}
