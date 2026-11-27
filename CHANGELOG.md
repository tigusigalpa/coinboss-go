# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-02-22

Initial release.

### Added

- `Client` with functional options: `WithBaseURL`, `WithHTTPClient`, `WithTimeout`,
  `WithAPIKey`, `WithUserAgent`, `WithRetry`, `WithRateLimit`, `WithCache`,
  `WithStreamURL`, `WithStreamReconnect`, `WithStreamBackfill`.
- All 298 public REST endpoints across 20 generated service groups
  (`Markets`, `Futures`, `OpenInterest`, `Funding`, `LongShort`, `Liquidations`,
  `LiquidationModels`, `OrderBook`, `Basis`, `Exchanges`, `ETF`, `Options`, `CME`,
  `Hyperliquid`, `Stocks`, `Categories`, `Indices`, `OnChain`, `Aggregates`, `Meta`).
- `stream` package: stdlib-only RFC 6455 WebSocket client for
  `wss://www.coinboss.com/ws` (history burst, price snapshot, live liquidation and
  price frames).
- `StreamService` supervisor: automatic reconnect with backoff, gap backfill via
  the REST liquidation feed, and duplicate-print suppression.
- Typed `APIError` for the nine documented error codes, `AsAPIError` helper, and
  per-code `Is*` predicates; correct handling of `{"success": false}` at HTTP 200
  and envelope-free endpoints like `/api/health`.
- Retry with exponential backoff + jitter honoring `Retry-After` for `429`, `500`,
  and `503` responses.
- Client-side rate limiter synced to `X-RateLimit-*` headers and a TTL-aware
  in-memory response cache.
- Precision types: `Decimal` (string decimals) and `UnixMillis` (ms timestamps).
- `scripts/generate.py` — code generator producing the service files from the API
  catalog and OpenAPI spec.
- Unit tests (envelope, error codes, retries, rate limit, cache, params, fixtures,
  generated methods, stream, supervisor) and opt-in `integration` build tag tests.
- Examples: `funding-monitor`, `liquidation-feed`, `oi-dashboard`.
