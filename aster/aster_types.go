package main

// ExchangeInfoResponse is the response body of GET /fapi/v3/exchangeInfo.
type ExchangeInfoResponse struct {
	Symbols []ExchangeSymbol `json:"symbols"`
}

// ExchangeSymbol describes trading rules for one symbol.
type ExchangeSymbol struct {
	Symbol            string         `json:"symbol"`
	PricePrecision    int            `json:"pricePrecision"`
	QuantityPrecision int            `json:"quantityPrecision"`
	Filters           []SymbolFilter `json:"filters"`
}

// SymbolFilter is one entry of ExchangeSymbol.Filters. Only the fields
// relevant to order rounding (PRICE_FILTER.tickSize, LOT_SIZE.stepSize) are
// modeled; other filter types are decoded with their relevant fields left
// zero-valued.
type SymbolFilter struct {
	FilterType string `json:"filterType"`
	TickSize   string `json:"tickSize,omitempty"`
	MinPrice   string `json:"minPrice,omitempty"`
	MaxPrice   string `json:"maxPrice,omitempty"`
	StepSize   string `json:"stepSize,omitempty"`
	MinQty     string `json:"minQty,omitempty"`
	MaxQty     string `json:"maxQty,omitempty"`
}

// SymbolPrecision holds the resolved rounding rules for one symbol, derived
// from ExchangeInfoResponse by symbolPrecision().
type SymbolPrecision struct {
	PricePrecision    int
	QuantityPrecision int
	TickSize          float64
	StepSize          float64
}

// PositionRiskEntry is one entry of GET /fapi/v3/positionRisk's response —
// AsterDex's Binance-compatible richer position snapshot (includes markPrice
// and liquidationPrice, which the ACCOUNT_UPDATE WS event does not carry).
type PositionRiskEntry struct {
	Symbol           string `json:"symbol"`
	PositionAmt      string `json:"positionAmt"`
	EntryPrice       string `json:"entryPrice"`
	MarkPrice        string `json:"markPrice"`
	UnrealizedProfit string `json:"unRealizedProfit"`
	LiquidationPrice string `json:"liquidationPrice"`
	MarginType       string `json:"marginType"`
	IsolatedMargin   string `json:"isolatedMargin"`
	PositionSide     string `json:"positionSide"`
}

// AccountInfoResponse is the response body of GET /fapi/v3/account — only the
// account-level totals relevant to AccountPayload are modeled; the endpoint's
// own per-asset/per-position breakdown arrays are left undecoded.
type AccountInfoResponse struct {
	TotalWalletBalance    string `json:"totalWalletBalance"`
	TotalUnrealizedProfit string `json:"totalUnrealizedProfit"`
	TotalMarginBalance    string `json:"totalMarginBalance"`
	AvailableBalance      string `json:"availableBalance"`
}

// OrderResponse is the response body of the order endpoints
// (POST/PUT/DELETE/GET /fapi/v3/order, GET /fapi/v3/openOrder).
type OrderResponse struct {
	OrderID       int64  `json:"orderId"`
	ClientOrderID string `json:"clientOrderId"`
	Symbol        string `json:"symbol"`
	Status        string `json:"status"`
	Side          string `json:"side"`
	Type          string `json:"type"`
	Price         string `json:"price"`
	OrigQty       string `json:"origQty"`
	ExecutedQty   string `json:"executedQty"`
	AvgPrice      string `json:"avgPrice"`
	UpdateTime    int64  `json:"updateTime"`
}

// ListenKeyResponse is the response body of POST /fapi/v3/listenKey.
type ListenKeyResponse struct {
	ListenKey string `json:"listenKey"`
}

// ErrorResponse is the error body AsterDex returns on non-2xx responses.
type ErrorResponse struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
}
