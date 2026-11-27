package coinboss

import (
	"errors"
	"net/http"
	"strings"
	"time"
)

// DefaultBaseURL is the default CoinBoss REST API base URL — the bare
// host, since endpoint paths already carry the /api prefix.
const DefaultBaseURL = "https://www.coinboss.com"

// DefaultTimeout is the default HTTP timeout for a single request attempt.
const DefaultTimeout = 30 * time.Second

// DefaultRateLimit is the default local budget in requests per minute,
// matching the CoinBoss public quota per anonymous IP.
const DefaultRateLimit = 1200

// Version is the SDK version, also sent as the default User-Agent suffix.
const Version = "0.1.0"

// Client is the entry point of the CoinBoss Go SDK. It holds the HTTP
// configuration and exposes one service per API category. A Client is safe
// for concurrent use by multiple goroutines.
type Client struct {
	httpClient *http.Client
	baseURL    string
	apiKey     string
	userAgent  string
	retry      RetryConfig
	limiter    *rateLimiter
	cache      *responseCache
	streamCfg  streamConfig

	// Markets & Spot: coin lists, prices, market cap, performance, candles.
	Markets *MarketsService
	// Futures: derivatives tickers, screeners, volume, candles, RSI/MACD.
	Futures *FuturesService
	// OpenInterest: OI per coin, exchange and contract, plus history.
	OpenInterest *OpenInterestService
	// Funding: current, 8h-normalised, weighted, historical and
	// accumulated funding rates across venues.
	Funding *FundingService
	// LongShort: account ratio, position ratio and taker buy/sell —
	// kept as separate measures.
	LongShort *LongShortService
	// Liquidations: prints, per-coin and per-exchange totals, largest
	// orders and time series.
	Liquidations *LiquidationsService
	// LiquidationModels: model-based liquidation heatmaps, maps, cluster
	// levels and max pain. Estimates, not exchange data.
	LiquidationModels *LiquidationModelsService
	// OrderBook: order-book depth, spreads and market-order slippage.
	OrderBook *OrderBookService
	// Basis: perpetual basis, perp-vs-spot basis, delivery basis and
	// premium indexes.
	Basis *BasisService
	// Exchanges: exchange rankings, markets, balances, reserves and
	// transparency data.
	Exchanges *ExchangesService
	// ETF: spot-crypto ETF funds, flows, holdings and Grayscale premium.
	ETF *ETFService
	// Options: option OI, volume, put/call, max pain, IV and greeks.
	Options *OptionsService
	// CME: CME open interest, volume and CFTC Commitments of Traders.
	CME *CMEService
	// Hyperliquid: whales, tiers, vaults, positions and HYPE burn.
	Hyperliquid *HyperliquidService
	// Stocks: TradFi perpetuals (stock/index/commodity/forex) and
	// stock-underlying data.
	Stocks *StocksService
	// Categories: sector lists, coins per category and token unlocks.
	Categories *CategoriesService
	// Indices: index and indicator series (Fear & Greed, altseason,
	// cycle models, macro, sentiment, signals).
	Indices *IndicesService
	// OnChain: multi-chain explorers, rich lists, treasuries and BTC
	// on-chain metrics.
	OnChain *OnChainService
	// Aggregates: market-wide volumes, market cap, dominance and
	// stablecoin aggregates.
	Aggregates *AggregatesService
	// Meta: catalog, endpoint docs, OpenAPI, status, quality, changelog
	// and misc utilities (icons, FX, health).
	Meta *MetaService
	// Stream provides the CoinBoss WebSocket stream (liquidation prints
	// and price updates) with reconnect and gap backfill.
	Stream *StreamService
}

// NewClient creates a CoinBoss API client. No API key is required for the
// public API; pass WithAPIKey only when CoinBoss issued you one. Behaviour
// can be customized via Option values.
//
// Example:
//
//	client := coinboss.NewClient(
//	    coinboss.WithTimeout(15*time.Second),
//	    coinboss.WithCache(10*time.Second),
//	)
//	defer client.Close()
func NewClient(opts ...Option) *Client {
	c := &Client{
		httpClient: &http.Client{Timeout: DefaultTimeout},
		baseURL:    DefaultBaseURL,
		userAgent:  "coinboss-go/" + Version,
		retry:      defaultRetryConfig(),
		limiter:    newRateLimiter(DefaultRateLimit, time.Minute),
		streamCfg:  defaultStreamConfig(),
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.apiKey != "" {
		hc := *c.httpClient
		hc.CheckRedirect = protectAPIKey(hc.CheckRedirect)
		c.httpClient = &hc
	}
	c.Markets = &MarketsService{client: c}
	c.Futures = &FuturesService{client: c}
	c.OpenInterest = &OpenInterestService{client: c}
	c.Funding = &FundingService{client: c}
	c.LongShort = &LongShortService{client: c}
	c.Liquidations = &LiquidationsService{client: c}
	c.LiquidationModels = &LiquidationModelsService{client: c}
	c.OrderBook = &OrderBookService{client: c}
	c.Basis = &BasisService{client: c}
	c.Exchanges = &ExchangesService{client: c}
	c.ETF = &ETFService{client: c}
	c.Options = &OptionsService{client: c}
	c.CME = &CMEService{client: c}
	c.Hyperliquid = &HyperliquidService{client: c}
	c.Stocks = &StocksService{client: c}
	c.Categories = &CategoriesService{client: c}
	c.Indices = &IndicesService{client: c}
	c.OnChain = &OnChainService{client: c}
	c.Aggregates = &AggregatesService{client: c}
	c.Meta = &MetaService{client: c}
	c.Stream = newStreamService(c)
	return c
}

// Close releases idle resources held by the client (response cache and the
// underlying HTTP transport). The client must not be used afterwards.
func (c *Client) Close() error {
	if c.cache != nil {
		c.cache.close()
	}
	c.httpClient.CloseIdleConnections()
	return nil
}

func protectAPIKey(checkRedirect func(*http.Request, []*http.Request) error) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		origin := via[0].URL
		if req.URL.Scheme != origin.Scheme || !strings.EqualFold(req.URL.Host, origin.Host) {
			req.Header.Del("CB-API-KEY")
		}
		if checkRedirect != nil {
			return checkRedirect(req, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
}
