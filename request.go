package coinboss

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// CallInfo carries per-call metadata back to the caller. Attach one to a
// request via ContextWithCallInfo; it is populated on both success and
// failure (as far as a response was received).
type CallInfo struct {
	// RequestID is the X-Request-Id header of the response; quote it when
	// reporting issues to CoinBoss.
	RequestID string
	// RateLimitLimit is the server-advertised quota (requests per window).
	RateLimitLimit int
	// RateLimitRemaining is the remaining quota for the current window.
	RateLimitRemaining int
	// RateLimitReset is the Unix time (seconds) when the window resets.
	RateLimitReset int64
	// CacheStatus echoes the X-Cache response header (HIT, STALE or MISS).
	CacheStatus string
	// FromCache is true when the response was served by the client-side
	// cache enabled via WithCache.
	FromCache bool
}

type callInfoKey struct{}

// ContextWithCallInfo returns a context carrying info; after any SDK call
// made with the returned context, info contains the response metadata.
func ContextWithCallInfo(ctx context.Context, info *CallInfo) context.Context {
	return context.WithValue(ctx, callInfoKey{}, info)
}

func callInfoFrom(ctx context.Context) *CallInfo {
	if info, ok := ctx.Value(callInfoKey{}).(*CallInfo); ok {
		return info
	}
	return nil
}

// envelope is the outer shape of every CoinBoss response. Success is a
// *bool so a missing flag can be told apart from an explicit false — a few
// utility endpoints (e.g. /api/health) return bare payloads without the
// envelope.
type envelope struct {
	Success   *bool     `json:"success"`
	Code      ErrorCode `json:"code"`
	Error     string    `json:"error"`
	RequestID string    `json:"request_id"`
	Param     string    `json:"param"`
}

// get performs a GET request for path with the given query values and
// unmarshals a successful response body into out. It handles the client
// rate limiter, the optional response cache, envelope validation and
// retries on transient errors.
func (c *Client) get(ctx context.Context, path string, query url.Values, out any) error {
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	u := c.baseURL + path
	info := callInfoFrom(ctx)

	if c.cache != nil && info != nil {
		info.FromCache = false
	}
	if c.cache != nil {
		if body, ok := c.cache.get(u); ok {
			if info != nil {
				info.FromCache = true
			}
			return decodeInto(body, out)
		}
	}

	var lastErr error
	attempts := 1 + c.retry.MaxRetries
	internalRetried := false
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			delay := c.retryDelay(attempt, lastErr)
			if err := sleep(ctx, delay); err != nil {
				return err
			}
		}
		body, status, hdr, err := c.doOnce(ctx, u, info)
		if err != nil {
			lastErr = err
			if !isRetryableErr(err) {
				return err
			}
			continue
		}

		apiErr := checkEnvelope(body, status, hdr)
		if apiErr == nil {
			if c.cache != nil {
				c.cache.set(u, body)
			}
			return decodeInto(body, out)
		}

		lastErr = apiErr
		if !apiErr.retryable() {
			return apiErr
		}
		// INTERNAL is retried at most once per the error policy.
		if apiErr.Code == ErrCodeInternal {
			if internalRetried {
				return apiErr
			}
			internalRetried = true
		}
	}
	return lastErr
}

// doOnce performs a single HTTP GET and returns the raw body, status code
// and headers.
func (c *Client) doOnce(ctx context.Context, u string, info *CallInfo) ([]byte, int, http.Header, error) {
	if c.limiter != nil {
		if err := c.limiter.wait(ctx); err != nil {
			return nil, 0, nil, err
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("coinboss: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgentHeader())
	if c.apiKey != "" {
		req.Header.Set("CB-API-KEY", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("coinboss: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, resp.StatusCode, resp.Header, fmt.Errorf("coinboss: read body: %w", err)
	}

	if c.limiter != nil {
		c.limiter.update(resp.Header)
	}
	if info != nil {
		fillCallInfo(info, resp.Header)
	}
	return body, resp.StatusCode, resp.Header, nil
}

// checkEnvelope validates the CoinBoss response envelope: the top-level
// "success" flag is authoritative — some legacy endpoints return HTTP 200
// with {"success": false, "code": "REQUEST_FAILED"}.
func checkEnvelope(body []byte, status int, hdr http.Header) *APIError {
	var env envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return &APIError{
			Code:       ErrCodeInternal,
			HTTPStatus: status,
			Message:    fmt.Sprintf("invalid JSON response: %v", err),
			RequestID:  hdr.Get("X-Request-Id"),
		}
	}
	if env.Success == nil {
		// No envelope flag (e.g. /api/health): the HTTP status decides.
		if status >= 200 && status < 300 {
			return nil
		}
		return &APIError{
			Code:       codeForStatus(status),
			HTTPStatus: status,
			Message:    strings.TrimSpace(string(body)),
			RequestID:  hdr.Get("X-Request-Id"),
		}
	}
	if *env.Success {
		return nil
	}
	code := env.Code
	if code == "" {
		code = codeForStatus(status)
	}
	ae := &APIError{
		Code:       code,
		HTTPStatus: status,
		Message:    env.Error,
		RequestID:  env.RequestID,
		Param:      env.Param,
	}
	if ae.RequestID == "" {
		ae.RequestID = hdr.Get("X-Request-Id")
	}
	if code == ErrCodeRateLimited {
		if ra := hdr.Get("Retry-After"); ra != "" {
			if f, err := strconv.ParseFloat(ra, 64); err == nil {
				ae.RetryAfter = f
			}
		}
	}
	return ae
}

// codeForStatus maps an HTTP status to a CoinBoss error code when the body
// did not carry one.
func codeForStatus(status int) ErrorCode {
	switch status {
	case 400:
		return ErrCodeInvalidParam
	case 401:
		return ErrCodeUnauthorized
	case 403:
		return ErrCodeForbidden
	case 404:
		return ErrCodeNotFound
	case 429:
		return ErrCodeRateLimited
	case 500:
		return ErrCodeInternal
	case 501, 503:
		return ErrCodeUnavailable
	}
	return ErrCodeRequestFailed
}

// retryDelay computes the sleep before the next attempt: exponential
// backoff with jitter, overridden by Retry-After on 429 responses.
func (c *Client) retryDelay(attempt int, lastErr error) time.Duration {
	if ae, ok := lastErr.(*APIError); ok && ae.Code == ErrCodeRateLimited && ae.RetryAfter > 0 {
		return time.Duration(ae.RetryAfter*float64(time.Second)) + jitter(c.retry.BaseDelay, c.retry.Jitter)
	}
	d := float64(c.retry.BaseDelay) * math.Pow(2, float64(attempt-1))
	if d > float64(c.retry.MaxDelay) {
		d = float64(c.retry.MaxDelay)
	}
	return time.Duration(d) + jitter(time.Duration(d), c.retry.Jitter)
}

func jitter(base time.Duration, frac float64) time.Duration {
	if frac <= 0 {
		return 0
	}
	return time.Duration(rand.Float64() * frac * float64(base))
}

func isRetryableErr(err error) bool {
	// Transport-level failures (timeouts, resets) are worth retrying;
	// context cancellation is not.
	return !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func decodeInto(body []byte, out any) error {
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("coinboss: decode response: %w", err)
	}
	return nil
}

func fillCallInfo(info *CallInfo, hdr http.Header) {
	info.RequestID = hdr.Get("X-Request-Id")
	info.CacheStatus = hdr.Get("X-Cache")
	if v := hdr.Get("X-RateLimit-Limit"); v != "" {
		info.RateLimitLimit, _ = strconv.Atoi(v)
	}
	if v := hdr.Get("X-RateLimit-Remaining"); v != "" {
		info.RateLimitRemaining, _ = strconv.Atoi(v)
	}
	if v := hdr.Get("X-RateLimit-Reset"); v != "" {
		info.RateLimitReset, _ = strconv.ParseInt(v, 10, 64)
	}
}
