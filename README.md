# CoinBoss Golang SDK

[![Tests](https://github.com/tigusigalpa/coinboss-go/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/tigusigalpa/coinboss-go/actions/workflows/test.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/tigusigalpa/coinboss-go.svg)](https://pkg.go.dev/github.com/tigusigalpa/coinboss-go)
[![Go version](https://img.shields.io/badge/Go-1.22+-00ADD8?style=flat-square&logo=go)](https://go.dev/)
[![License](https://img.shields.io/badge/license-MIT-green?style=flat-square)](LICENSE)

> A Go client for the CoinBoss public API, with no external dependencies.

`coinboss-go` is a typed Go client for the [CoinBoss API](https://www.coinboss.com/api-docs)
— a crypto market-data service covering futures, funding rates, open interest, liquidations,
long/short ratios, order books, basis, ETFs, options, on-chain data, and more. It covers all
298 public REST endpoints plus the real-time liquidation/price WebSocket stream, and leans
entirely on the standard library, so adding it to your project won't drag in a tree of
transitive dependencies.

## Highlights

- Covers all **298 REST endpoints** across 20 service groups, plus the **WebSocket stream**.
- **No API key required** — the CoinBoss public API is anonymous (1200 req/min per IP).
- No third-party dependencies — the WebSocket client is a hand-rolled RFC 6455
  implementation on the standard library.
- WebSocket supervisor with **automatic reconnect, gap backfill via REST, and dedup**.
- Configured with functional options; every method takes a `context.Context` and the client
  is safe to share across goroutines.
- Automatic retries with exponential backoff and `Retry-After` honors for retryable codes
  (`429`, `500`, `503`).
- Typed `APIError` with the API's own error codes (`INVALID_PARAM`, `NOT_FOUND`,
  `RATE_LIMITED`, ...), plus helpers like `IsRateLimit()`, `AsAPIError()`.
- Response envelope handled correctly — `{"success": false}` bodies surface as typed
  errors even at HTTP 200, while endpoints like `/api/health` (no `success` field) decode
  normally.
- Precision-safe types: decimal-string fields map to `Decimal`, millisecond timestamps to
  `UnixMillis`, nullable fields to pointers.
- Optional in-memory response cache honoring each endpoint's documented server TTL.
- Client-side rate limiter synchronized with `X-RateLimit-*` response headers.

## Requirements

| Requirement  | Version                      |
|--------------|------------------------------|
| Go           | 1.22+                        |
| Dependencies | none (standard library only) |
| API key      | none (public API)            |

## Installation

```bash
go get github.com/tigusigalpa/coinboss-go
```

## Getting started

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    coinboss "github.com/tigusigalpa/coinboss-go"
)

func main() {
    ctx := context.Background()

    client := coinboss.NewClient(
        coinboss.WithTimeout(15*time.Second),
        coinboss.WithRetry(3, time.Second), // 3 attempts, 1s initial backoff
    )
    defer client.Close()

    // Current BTC funding rates across venues.
    funding, err := client.Funding.GetFundingCoin(ctx, "BTC")
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("BTC avg funding: %.4f%% (OI-weighted %.4f%%)\n",
        funding.Avg*100, funding.OIWeighted*100)

    // Aggregated OI history for the last week.
    oi, err := client.OpenInterest.GetHistory(ctx, "BTC",
        &coinboss.OpenInterestHistoryParams{Hours: 168})
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("OI buckets: %d\n", len(oi.Data))
}
```

## WebSocket stream

```go
liqs, err := client.Stream.SubscribeLiquidations(ctx)
if err != nil {
    log.Fatal(err)
}
for l := range liqs {
    fmt.Printf("%s %s %s $%s\n", l.Exchange, l.Symbol, l.Side, l.ValueUSD)
}
```

`client.Stream` connects to `wss://www.coinboss.com/ws`, delivers the connect-time history
burst and price snapshot, then live liquidation and price frames. On disconnect it
reconnects with backoff, backfills the gap through the REST feed
(`/api/liquidations/feed`), and deduplicates prints. Use `Stream.Events(ctx)` for the raw
event channel — event types are `EventHistory`, `EventPriceSnapshot`, `EventLiquidation`,
`EventPrice`, `EventBackfill`, and `EventError`.

## Services

| Field                 | Covers                                                              |
|-----------------------|---------------------------------------------------------------------|
| `Markets`             | Spot coins, prices, market cap, performance, candles                |
| `Futures`             | Derivatives tickers, screeners, volume, klines, RSI/MACD            |
| `OpenInterest`        | OI per coin / exchange / contract, history, summary                 |
| `Funding`             | Current, weighted, historical and accumulated funding rates         |
| `LongShort`           | Account ratio, position ratio, taker buy/sell                       |
| `Liquidations`        | Prints, totals, largest orders, time series                         |
| `LiquidationModels`   | Model-based liquidation heatmaps, clusters, max pain                |
| `OrderBook`           | Depth, spreads, market-order slippage                               |
| `Basis`               | Perp basis, perp-vs-spot, delivery basis, premium indexes           |
| `Exchanges`           | Rankings, markets, balances, reserves, transparency                 |
| `ETF`                 | Spot-crypto ETF funds, flows, holdings, Grayscale premium           |
| `Options`             | Option OI, volume, put/call, max pain, IV, greeks                   |
| `CME`                 | CME OI, volume, CFTC Commitments of Traders                         |
| `Hyperliquid`         | Whales, tiers, vaults, positions, HYPE burn                         |
| `Stocks`              | TradFi perpetuals (stock/index/commodity/forex)                     |
| `Categories`          | Sector lists, coins per category, token unlocks                     |
| `Indices`             | Fear & Greed, altseason, cycle models, macro, sentiment             |
| `OnChain`             | Explorers, rich lists, treasuries, BTC on-chain metrics             |
| `Aggregates`          | Market-wide volume, market cap, dominance, stablecoins              |
| `Meta`                | Catalog, endpoint docs, OpenAPI, status, FX, health                 |

## Configuration

```go
client := coinboss.NewClient(
    coinboss.WithBaseURL("https://www.coinboss.com"),  // default
    coinboss.WithHTTPClient(myHTTPClient),
    coinboss.WithTimeout(20*time.Second),
    coinboss.WithAPIKey("CB-API-KEY"),                 // only if CoinBoss issued you one
    coinboss.WithUserAgent("my-app/1.0"),
    coinboss.WithRetry(4, 500*time.Millisecond),
    coinboss.WithRateLimit(1200, time.Minute),         // default = the public limit
    coinboss.WithCache(5*time.Second),                 // per-endpoint TTL-aware cache
    coinboss.WithStreamURL("wss://www.coinboss.com/ws"),
    coinboss.WithStreamReconnect(250*time.Millisecond, 30*time.Second),
    coinboss.WithStreamBackfill(true),
)
```

## Error handling

```go
resp, err := client.Funding.GetFundingCoin(ctx, "BTC")
if err != nil {
    if ae := coinboss.AsAPIError(err); ae != nil {
        switch {
        case ae.IsRateLimit():      // 429
        case ae.IsNotFound():       // 404
        case ae.IsInvalidParam():   // 400
        default:
            log.Printf("api error %s: %s (request %s)", ae.Code, ae.Message, ae.RequestID)
        }
    }
}
```

## Examples

- [`examples/funding-monitor`](examples/funding-monitor) — market-wide funding rates ranked by extremity.
- [`examples/liquidation-feed`](examples/liquidation-feed) — REST snapshot + live WebSocket liquidation stream.
- [`examples/oi-dashboard`](examples/oi-dashboard) — per-exchange OI snapshot + terminal sparkline.

## Testing

```bash
go test ./...                                # unit tests (hermetic, httptest-based)
go test -tags=integration -run Integration ./...   # hits the live API
```

## License

MIT — see [LICENSE](LICENSE). © 2026 Igor Sazonov.
