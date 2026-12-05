# Aster

Exchange connector for [AsterDex](https://asterdex.com) Futures V3. Streams market data and manages orders, positions and account equity for one or more accounts.

This service is a **client of a Quantbook server**: it dials the server's WebSocket (`/ws`), publishes
market data, order updates, positions and account equity, and executes the orders the server routes to it.
It does not listen on any port of its own. You need a reachable Quantbook server before it is useful.

## Requirements

- A running Quantbook server (default `ws://localhost:8080/ws`).
- AsterDex credentials (see [Credentials](#credentials)).
- At least one **route** on the Quantbook server whose `venue` equals this service's `name` (see [Routes](#routes)).
- Go 1.25+ if building from source.

## Build and run

```bash
go build -o aster .                       # from this directory
cp config.example.yml config.yml           # then edit
ASTER_PRIVATE_KEY=0x... ./aster -config ./config.yml
```

`-config` defaults to `services/aster/config.yml` relative to the working directory, so pass it explicitly
when running standalone. Logs go to stdout/stderr. The service reconnects to both the Quantbook server and
the venue with exponential backoff (`reconnect_base_ms` → `reconnect_max_ms`). Config is read once at
startup; restart to apply changes. If you run it under the Quantbook server's process supervisor instead,
start/stop it from the Services panel, logs go to `logs.txt`, and `auto_start: false` stops it being
restarted automatically when the server restarts.

## Configuration

Copy `config.example.yml` (every option is commented there). The fields you will actually touch:

| Field | Meaning |
|---|---|
| `name` | Service identity; also the default `venue`. Must match your routes' `venue`. |
| `aster_rest_url`, `aster_ws_url` | Testnet by default (`fapi.asterdex-testnet.com`, `fstream.asterdex-testnet.com`); set the mainnet equivalents for production. |
| `symbols` | List of `{aster_symbol, symbol}`: venue symbol (`BTCUSDT`) → Quantbook symbol (`BTC-USDT`). |
| `book_depth` | Order-book depth subscribed. |
| `eip712_domain` | EIP-712 signing domain (`name`, `version`, `chain_id`, `verifying_contract`). Keep the example values unless AsterDex changes them. |
| `slippage_pct` | Slippage cap for market orders, in percent (default `3.0`). |
| `user_address`, `signer_address`, `private_key_hex` | Single-account credentials. |
| `accounts` | Multi-account list; overrides the single-account fields. |

### Credentials

- **`user_address`** is the main AsterDex account holding the funds.
- **`signer_address`** and **`private_key_hex`** are the **API wallet** address and its key, authorised to trade for `user_address`. Do not use your main wallet key.
- Run several accounts with `accounts:` (give each an `account_id`) and point each route's `account_id` at one of them.

Never commit a config containing a real private key. Prefer the `ASTER_PRIVATE_KEY` environment variable, which always
overrides `private_key_hex` (single-account setups only), and `QUANTBOOK_API_KEY` for the server API key.

### Authenticating to the Quantbook server

If the server has a master password set, the WebSocket dial and the route lookup need an API key: generate one in
the server's Explorer → **API Keys** panel and set `quantbook_api_key` (or `QUANTBOOK_API_KEY`). Without it you
will see `websocket: bad handshake` (HTTP 401) in the logs.

## Routes

A route binds a symbol to this venue (and, optionally, an account) on the Quantbook server. At startup the
service fetches `GET <server>/routes` and keeps only routes with `venue == name`; it also watches
`changes.<venue>.>` for live route changes. **With no matching route, the service connects but trades nothing.**

```bash
curl -X POST http://localhost:8080/routes -H 'Content-Type: application/json' -d '{
  "route_id": "aster-1",
  "venue": "aster",
  "symbol": "BTC-USDT",
  "tick_size": 0.1,
  "book_depth": 20,
  "topics": {"market": "market.aster.BTC-USDT", "order": "order.aster.aster-1.BTC-USDT"}
}'
```

`account_id` must match an `account_id` in the `accounts:` list when you run several accounts; leave it empty
for the single-account shorthand. Optional route fields: `maker_fee_percent` / `taker_fee_percent` (used for fee
estimates), `size_decimals`, and order-entry defaults for the terminal UI.

## What it publishes and consumes

| Direction | Topic | Content |
|---|---|---|
| publishes | `market.aster.<symbol>` | `ticker` and `snapshot` (order book) and `trade` envelopes |
| publishes | `order.aster.<route_id>.<symbol>.<status>` | order lifecycle: `relaying`, `open`, `partial`, `filled`, `cancelled`, `exception` |
| publishes | `position.aster.<route_id>.<symbol>` | live position: size, entry, mark, liquidation price, uPnL, funding, fees |
| publishes | `account.aster.<account_id>` | equity, balance, margin used, available balance, open positions |
| publishes | `changes.service.aster.venue_status` | `connected` / `reconnecting` for the venue socket |
| consumes | `order.aster.>` | order requests; the topic suffix selects the action: none = place, `.cancel`, `.reprice`, `.resize`, `.sync` |
| consumes | `expiry.aster.>` | TTL-expiry notices; the order is cancelled on the venue |
| consumes | `changes.aster.>` | live route add/update/delete |

Orders carry `order_id`, `symbol`, `side` (`buy`/`sell`), `qty`, optional `price` (omit for market),
`reduce_only`, `post_only`. Market orders use `slippage_pct` as a protective cap.

On startup the service **reconciles** its believed-open orders against the venue's actual open orders, so a
restart does not lose track of resting orders.

## Mark price and unrealized PnL

Position and account `mark_price` / `unrealized_pnl` stay live between fills by taking the freshest of, in order:

1. AsterDex's `<symbol>@markPrice@1s` tick, if one arrived within the last 5 s;
2. the live order-book mid;
3. the last trade price (when the book is one-sided);
4. a stale real tick, as a last resort before falling back to a REST snapshot.

Equity is wallet balance (REST) plus this live unrealized PnL.

**Testnet caveat:** the AsterDex testnet stream has been observed never to emit `@markPrice` ticks (the subscribe
is acked, then silence) and its REST mark can be minutes stale. The book-mid fallback exists for this case. The
log shows one line per symbol — `no fresh markPrice tick in 5s — using book mid/last trade as mark` — when it kicks in.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `websocket: bad handshake` | Server has auth on and `quantbook_api_key` is missing/revoked. |
| Connected but no market data | No route with `venue: aster` for the configured symbol, or the symbol mapping in `symbols`/`markets` is wrong. |
| Orders rejected with `exception` | Check the `message` in the envelope and the logs: usually a signing/credential problem, size/price precision, or insufficient margin. |
| Positions/equity are zero | Wrong account address/index, or credentials belong to a different account than the one holding funds. |
