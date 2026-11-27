// Package coinboss provides an idiomatic Go client for the CoinBoss public
// market-data API (https://www.coinboss.com/api-docs).
//
// The SDK covers 298 public GET endpoints grouped into 20 services:
// markets, futures, open interest, funding, long/short ratios, liquidations,
// order-book liquidity, basis, exchanges, ETFs, options, CME/CFTC,
// Hyperliquid, stocks, categories, indices, on-chain data, market aggregates
// and meta utilities — plus one WebSocket stream of liquidation prints and
// price updates. Public data is available without an API key.
//
// # Quick start
//
//	client := coinboss.NewClient()
//	defer client.Close()
//
//	ctx := context.Background()
//	funding, err := client.Funding.GetFundingCoin(ctx, "BTC")
//
// Every method takes a context.Context as its first argument and returns a
// typed response struct. CoinBoss API errors carry a stable ErrorCode and
// can be extracted with AsAPIError. Transport errors wrap their causes.
//
// # Conventions
//
//   - Coins are upper-case base symbols (BTC, PEPE); multiplier contracts
//     (1000PEPE, kPEPE) are merged into the base coin.
//   - Exchange ids are lower-case (binance, okx, bybit, hyperliquid).
//   - Fields ending in _usd are USD notional; _pct fields are percents
//     (1.5 == 1.5%). Funding rates are fractions, not percents
//     (0.0001 == 0.01%); *_8h fields are normalised to an 8h interval.
//   - Timestamps are Unix epoch milliseconds UTC, exposed as coinboss.
//     UnixMillis.
//   - Fields marked nullable in the schema use pointers so callers
//     can distinguish "unknown" from a measured zero.
//   - CoinBoss documents server cache TTLs by endpoint. WithCache enables
//     an independent fixed TTL for successful responses within the client.
//
// # Rate limiting, retries and caching
//
// The client ships with a token-bucket rate limiter set to the public quota
// (1200 requests/minute) and retries transient failures (429 RATE_LIMITED,
// 500 INTERNAL, 501/503 UNAVAILABLE, 502/504 gateway errors) with exponential
// backoff and jitter. Client-side response caching is opt-in via WithCache.
package coinboss
