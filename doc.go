// Package coinboss provides an idiomatic Go client for the CoinBoss public
// market-data API (https://www.coinboss.com/api-docs).
//
// The API exposes 299 public GET endpoints grouped into 21 categories —
// markets, futures, open interest, funding, long/short ratios, liquidations,
// order-book liquidity, basis, exchanges, ETFs, options, CME/CFTC,
// Hyperliquid, stocks, categories, indices, on-chain data, market aggregates
// and meta utilities — plus one WebSocket stream of liquidation prints and
// price updates. No API key is required; every endpoint is plain HTTPS GET
// returning JSON.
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
// typed response struct. Errors are returned as *coinboss.APIError with a
// stable coinboss.ErrorCode.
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
//   - null != 0: fields that may be null or absent are pointers so callers
//     can distinguish "unknown" from a measured zero.
//   - Every response carries an HTTP cache TTL on the server side; polling
//     faster than the TTL returns identical data and consumes rate budget.
//     Enable WithCache for a client-side cache.
//
// # Rate limiting, retries and caching
//
// The client ships with a token-bucket rate limiter set to the public quota
// (1200 requests/minute) and retries transient failures (429 RATE_LIMITED,
// 500 INTERNAL, 503 UPSTREAM_FAILED, 501/503 UNAVAILABLE) with exponential
// backoff and jitter. Client-side response caching is opt-in via WithCache.
package coinboss
