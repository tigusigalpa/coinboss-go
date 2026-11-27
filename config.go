package coinboss

import (
	"net/http"
	"strings"
	"time"
)

// Option configures a Client created by NewClient.
type Option func(*Client)

// WithHTTPClient sets a custom *http.Client (e.g. a custom transport,
// proxy or instrumentation).
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// WithBaseURL overrides the REST base URL — mainly useful for tests that
// point the client at an httptest.Server.
func WithBaseURL(u string) Option {
	return func(c *Client) {
		if u != "" {
			c.baseURL = strings.TrimRight(u, "/")
		}
	}
}

// WithTimeout sets the timeout for each HTTP attempt. Apply it after
// WithHTTPClient to override a custom client's timeout without mutating it.
func WithTimeout(d time.Duration) Option {
	return func(c *Client) {
		if d > 0 {
			hc := *c.httpClient
			hc.Timeout = d
			c.httpClient = &hc
		}
	}
}

// WithAPIKey sets the optional CB-API-KEY header. The public API requires
// no key; issued keys use a separate per-key quota.
func WithAPIKey(key string) Option {
	return func(c *Client) { c.apiKey = key }
}

// WithUserAgent overrides the default User-Agent ("coinboss-go/<version>").
func WithUserAgent(ua string) Option {
	return func(c *Client) {
		if ua != "" {
			c.userAgent = ua
		}
	}
}

// WithRetry configures retry behaviour for transient failures: 429
// RATE_LIMITED (honours Retry-After), 500 INTERNAL (at most one retry),
// 503 UPSTREAM_FAILED, 501/503 UNAVAILABLE, and 502/504 gateway errors.
// Other 4xx responses are returned immediately.
func WithRetry(r RetryConfig) Option {
	return func(c *Client) { c.retry = r.withDefaults() }
}

// WithRateLimit sets the client-side token-bucket rate limiter to n
// requests per interval. The limiter is enabled by default at the public
// anonymous quota (1200 requests/minute). Set n <= 0 to disable.
//
// For a "polite" client pick a value well below the quota, e.g.
// WithRateLimit(720, time.Minute) keeps usage under 60%.
func WithRateLimit(n int, interval time.Duration) Option {
	return func(c *Client) {
		if n <= 0 || interval <= 0 {
			c.limiter = nil
			return
		}
		c.limiter = newRateLimiter(n, interval)
	}
}

// WithCache enables the client-side response cache with the given TTL.
// Disabled by default. Cached responses are keyed by the full request URL;
// polling faster than TTL returns identical bytes without consuming rate
// budget. Choose a TTL consistent with the endpoint's server-side cache
// (meta.cache_ttl_s).
func WithCache(ttl time.Duration) Option {
	return func(c *Client) {
		if ttl > 0 {
			if c.cache != nil {
				c.cache.close()
			}
			c.cache = newResponseCache(ttl)
		}
	}
}

// RetryConfig configures automatic retries for transient failures.
type RetryConfig struct {
	// MaxRetries is the maximum number of retries after the initial
	// attempt (zero or less disables retries; INTERNAL errors are retried at most
	// once regardless).
	MaxRetries int
	// BaseDelay is the first backoff delay.
	BaseDelay time.Duration
	// MaxDelay caps the exponential backoff.
	MaxDelay time.Duration
	// Jitter adds up to Jitter*delay of random jitter to each sleep.
	Jitter float64
}

func defaultRetryConfig() RetryConfig {
	return RetryConfig{
		MaxRetries: 3,
		BaseDelay:  500 * time.Millisecond,
		MaxDelay:   30 * time.Second,
		Jitter:     0.4,
	}
}

func (r RetryConfig) withDefaults() RetryConfig {
	d := defaultRetryConfig()
	if r.BaseDelay <= 0 {
		r.BaseDelay = d.BaseDelay
	}
	if r.MaxDelay <= 0 {
		r.MaxDelay = d.MaxDelay
	}
	if r.Jitter == 0 {
		r.Jitter = d.Jitter
	}
	return r
}

// WithStreamURL overrides the default WebSocket URL
// (wss://www.coinboss.com/ws) — useful for tests.
func WithStreamURL(u string) Option {
	return func(c *Client) {
		if u != "" {
			c.streamCfg.url = u
		}
	}
}

// WithStreamReconnect configures WebSocket reconnect behaviour: the
// minimum and maximum backoff between attempts.
func WithStreamReconnect(minDelay, maxDelay time.Duration) Option {
	return func(c *Client) {
		if minDelay > 0 {
			c.streamCfg.minDelay = minDelay
		}
		if maxDelay > 0 {
			c.streamCfg.maxDelay = maxDelay
		}
	}
}

// WithStreamBackfill enables or disables HTTP gap-backfill after a
// WebSocket reconnect: missed liquidation prints are fetched through the
// REST feed endpoint and merged into the stream without duplicates.
// Enabled by default.
func WithStreamBackfill(enabled bool) Option {
	return func(c *Client) { c.streamCfg.backfill = enabled }
}

type streamConfig struct {
	url      string
	minDelay time.Duration
	maxDelay time.Duration
	backfill bool
}

func defaultStreamConfig() streamConfig {
	return streamConfig{
		url:      "wss://www.coinboss.com/ws",
		minDelay: 500 * time.Millisecond,
		maxDelay: 30 * time.Second,
		backfill: true,
	}
}
