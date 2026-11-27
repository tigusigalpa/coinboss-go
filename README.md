# CoinBoss Golang Client/SDK/Library

![CoinBoss API Go SDK](https://i.postimg.cc/9MBbDV7Z/coinboss-api-go-golang-github-sdk.jpg)

[![CI](https://github.com/tigusigalpa/coinboss-go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tigusigalpa/coinboss-go/actions/workflows/ci.yml)
[![Tests](https://github.com/tigusigalpa/coinboss-go/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/tigusigalpa/coinboss-go/actions/workflows/test.yml)
[![Go Version](https://img.shields.io/badge/Go-1.22+-00ADD8?style=flat-square&logo=go)](https://go.dev/)
[![License](https://img.shields.io/badge/license-MIT-green?style=flat-square)](LICENSE)
[![CodeQL](https://github.com/tigusigalpa/coinboss-go/actions/workflows/codeql.yml/badge.svg?branch=main)](https://github.com/tigusigalpa/coinboss-go/actions/workflows/codeql.yml)
[![Codecov](https://codecov.io/gh/tigusigalpa/coinboss-go/graph/badge.svg)](https://codecov.io/gh/tigusigalpa/coinboss-go)
[![GitHub Release](https://img.shields.io/github/v/release/tigusigalpa/coinboss-go?style=flat-square)](https://github.com/tigusigalpa/coinboss-go/releases)
[![GoDoc](https://img.shields.io/badge/godoc-reference-blue?style=flat-square&logo=go)](https://pkg.go.dev/github.com/tigusigalpa/coinboss-go)

`coinboss-go` is a Go client for CoinBoss market data. Use it to pull funding rates and open interest into a monitor, compare liquidity across exchanges, or collect liquidation prints and futures price updates over WebSocket. The SDK covers 298 REST endpoints in the included API catalog and uses only the Go standard library. The public API works without a key. [CoinBoss API reference](https://www.coinboss.com/api-docs)

## Install

Requires Go 1.22 or later.

```bash
go get github.com/tigusigalpa/coinboss-go
```

## Read BTC funding and open interest

Create one client per process or integration and share it across goroutines. A context deadline bounds the full operation, including rate-limit waits and retries. The HTTP timeout applies to each attempt.

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    "github.com/tigusigalpa/coinboss-go"
)

func main() {
    if err := run(); err != nil {
        log.Fatal(err)
    }
}

func run() error {
    client := coinboss.NewClient(coinboss.WithTimeout(8 * time.Second))
    defer client.Close()

    ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
    defer cancel()

    funding, err := client.Funding.GetFundingCoin(ctx, "BTC")
    if err != nil {
        return fmt.Errorf("fetch BTC funding: %w", err)
    }
    fmt.Printf("BTC average funding %.4f%%, OI-weighted %.4f%%\n",
        funding.Avg*100, funding.OIWeighted*100)

    history, err := client.OpenInterest.GetHistory(ctx, "BTC",
        &coinboss.OpenInterestHistoryParams{Hours: 168})
    if err != nil {
        return fmt.Errorf("fetch BTC open interest: %w", err)
    }
    fmt.Printf("Received %d hourly OI buckets\n", len(history.Data))
    return nil
}
```

Use base coin symbols such as `BTC` or `PEPE` for coin-level queries, contract symbols such as `BTCUSDT` where the endpoint expects a trading pair, and lowercase IDs such as `binance` or `okx` for exchanges. Optional parameter structs accept `nil`. Zero-valued fields are omitted from the URL, so the server applies its defaults.

### Read the units before aggregating

| Field or type | Meaning |
| --- | --- |
| Funding rates | Fractions. Multiply by 100 for display as a percent. Fields ending in `_8h` use an eight-hour interval. |
| Fields ending in `_pct` | Percent values. A value of `1.5` means 1.5%. |
| Fields ending in `_usd` | USD amounts or notionals, as described by the endpoint. |
| `coinboss.UnixMillis` | Unix epoch milliseconds. Call `.Time()` to get a UTC `time.Time`. Stream timestamps are `int64` milliseconds. |
| `coinboss.Decimal` | Original decimal text for fields declared as decimal strings. Use `.Rat()` for exact arithmetic or `.Float()` for a `float64`. |
| Nullable fields | Fields marked nullable in the schema use pointers where the Go value type requires them. A nil pointer means the value is unavailable or absent. |

`Liquidations` reports observed prints and totals. `LiquidationModels` returns estimated levels, heatmaps and max-pain values.

## Stream liquidations and futures prices

Use `Stream.Events(ctx)` when you need to distinguish connect-time history, snapshots, live updates and backfill. The server starts pushing data as soon as the WebSocket connects.

```go
package main

import (
    "context"
    "fmt"
    "log"
    "os"
    "os/signal"

    "github.com/tigusigalpa/coinboss-go"
    "github.com/tigusigalpa/coinboss-go/stream"
)

func main() {
    if err := run(); err != nil {
        log.Fatal(err)
    }
}

func run() error {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
    defer stop()

    client := coinboss.NewClient()
    defer client.Close()

    events, err := client.Stream.Events(ctx)
    if err != nil {
        return fmt.Errorf("connect to CoinBoss: %w", err)
    }

    for event := range events {
        switch event.Type {
        case stream.EventHistory:
            fmt.Printf("Received %d recent prints\n", len(event.Liquidations))
        case stream.EventPriceSnapshot:
            fmt.Printf("Received %d futures prices\n", len(event.Snapshot))
        case stream.EventLiquidation, stream.EventBackfill:
            print := event.Liquidation
            fmt.Printf("%s %s %s %s $%s\n",
                event.Type, print.Exchange, print.Symbol, print.Side, print.ValueUSD)
        case stream.EventPrice:
            fmt.Printf("%s %g\n", event.Price.Symbol, event.Price.Price)
        }
    }
    return nil
}
```

- `SubscribeLiquidations(ctx)` combines history, backfilled and live prints in one typed channel. Use `Events` to keep their origin.
- `SubscribePrices(ctx)` delivers individual price changes. Read the initial price map from `EventPriceSnapshot` via `Events`.
- Each subscription opens its own connection. Read its channel promptly to keep the connection moving, and cancel its context when you stop. `Client.Close()` releases REST resources. The subscription context controls the stream lifetime.
- The initial connection attempt returns its error directly. After a successful connection, the SDK reconnects with backoff. By default it then queries up to 1,000 liquidation prints from the last hour, emits recovered prints in timestamp order and suppresses recently seen duplicates. Recovery is best-effort and depends on the REST feed's coverage and availability. After reconnect, `Events` delivers a new price snapshot and resumes with live price ticks.

## Client settings

| Option | Default or behavior |
| --- | --- |
| `WithBaseURL(url)` | `https://www.coinboss.com`. Methods append paths that already include `/api`. |
| `WithHTTPClient(client)` | Internal `http.Client` with a 30-second timeout. Supply a custom client for a proxy, an instrumented transport or other HTTP settings. |
| `WithTimeout(duration)` | 30 seconds per attempt for the internal client. Apply after `WithHTTPClient` to override the supplied client's timeout for this SDK instance. |
| `WithAPIKey(key)` | Anonymous by default. An issued key uses the `CB-API-KEY` header and its own quota. The header stays on the original HTTP origin. |
| `WithUserAgent(value)` | `coinboss-go/<version>`. |
| `WithRetry(config)` | Up to three retries, 500 ms initial backoff and a 30-second exponential cap before jitter. An `INTERNAL` error gets at most one retry. Set `MaxRetries` to zero to make a single attempt. |
| `WithRateLimit(n, interval)` | Local token bucket at 1,200 requests per minute per client. It also pauses when the server reports an exhausted window and a future reset. Set `n` to zero to disable the local limiter. |
| `WithCache(ttl)` | Off by default. A fixed in-memory TTL per full request URL. Choose it based on the endpoint's update cadence and how fresh your data needs to be. |
| `WithStreamURL(url)` | `wss://www.coinboss.com/ws`. The stream uses a separate connection from the REST transport. |
| `WithStreamReconnect(min, max)` | 500 ms initial delay and a 30-second maximum. |
| `WithStreamBackfill(enabled)` | Enabled. The recovery request bypasses the local response cache. |

`WithRetry` accepts a `RetryConfig` struct. For example, this configuration allows up to two retries after the first attempt.

```go
client := coinboss.NewClient(
    coinboss.WithRetry(coinboss.RetryConfig{
        MaxRetries: 2,
        BaseDelay:  250 * time.Millisecond,
        MaxDelay:   5 * time.Second,
    }),
    coinboss.WithRateLimit(120, time.Minute),
    coinboss.WithCache(5*time.Second),
)
defer client.Close()
```

The anonymous server quota is shared by clients using the same IP. Set an appropriate local budget if you run several workers on one host. Check the endpoint's documented server TTL before choosing a poll interval. An SDK cache hit uses no HTTP request, while an upstream cache hit still travels over the network. [CoinBoss API catalog](https://www.coinboss.com/api-docs)

## Errors and request metadata

Use `AsAPIError` to read the CoinBoss code, HTTP status, parameter name, and request ID. The SDK also checks `success: false` on legacy HTTP 200 responses. Rate-limit responses can include a `Retry-After` delay. Use the standard `errors.Is` API to identify context cancellation or a deadline.

```go
var info coinboss.CallInfo
callCtx := coinboss.ContextWithCallInfo(ctx, &info)
_, err := client.Funding.GetFundingCoin(callCtx, "BTC")
if err != nil {
    if apiErr := coinboss.AsAPIError(err); apiErr != nil {
        log.Printf("CoinBoss code=%s status=%d request=%s: %s",
            apiErr.Code, apiErr.HTTPStatus, apiErr.RequestID, apiErr.Message)
    } else {
        log.Printf("funding request: %v", err)
    }
} else {
    log.Printf("local_cache=%t server_cache=%s request=%s",
        info.FromCache, info.CacheStatus, info.RequestID)
}
```

Give each concurrent request its own `CallInfo`. On a local cache hit, `FromCache` is true and the server header fields are empty. For an HTTP request, `CacheStatus` reflects the server's `X-Cache` header when available.

## Service map

| Client field | Data |
| --- | --- |
| `Markets`, `Futures` | Spot and derivatives prices, tickers, screeners, candles and indicators |
| `OpenInterest`, `Funding`, `LongShort` | OI by market and exchange, funding history, account/position ratios and taker flow |
| `Liquidations`, `LiquidationModels` | Liquidation prints and totals, estimated heatmaps and levels |
| `OrderBook`, `Basis`, `Exchanges` | Depth, spread, slippage, basis, exchange rankings and reserves |
| `ETF`, `Options`, `CME` | Fund flows and holdings, options OI/volume/IV, futures and CFTC reports |
| `Hyperliquid`, `Stocks` | Hyperliquid positions and vaults, TradFi perpetuals and their underlyings |
| `Categories`, `Indices`, `Aggregates` | Sectors, unlocks, sentiment and cycle indicators, market-wide aggregates |
| `OnChain`, `Meta` | Explorers, on-chain metrics, API catalog, endpoint status and health |
| `Stream` | WebSocket history, liquidation prints, price snapshots and price ticks |

[Go package reference](https://pkg.go.dev/github.com/tigusigalpa/coinboss-go)

## Runnable examples

| Command | What it shows |
| --- | --- |
| `go run ./examples/funding-monitor` | Rank coins by absolute funding rate and inspect the top coin across exchanges. |
| `go run ./examples/oi-dashboard` | Show BTC open interest by venue and plot hourly totals in the terminal. |
| `go run ./examples/liquidation-feed` | Fetch a recent REST snapshot and follow the WebSocket liquidation feed until Ctrl+C. |

## Development

```bash
go test -race ./...
go vet ./...
golangci-lint config verify
golangci-lint run
```

Unit tests use local fixtures, HTTP test servers and WebSocket test peers. The optional integration suite calls the live API.

```bash
go test -tags=integration -run Integration -timeout 120s ./...
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the service generator and fixture workflow.

## License

[MIT](LICENSE). Copyright © 2026 Igor Sazonov.
