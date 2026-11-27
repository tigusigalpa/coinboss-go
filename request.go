package coinboss

import (
	"bytes"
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
type bypassCacheKey struct{}

// ContextWithCallInfo returns a context carrying info; after any SDK call
// made with the returned context, info contains the response metadata.
// Use a separate CallInfo for each concurrent call.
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
	if info != nil {
		*info = CallInfo{}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cache := c.cache
	if ctx.Value(bypassCacheKey{}) != nil {
		cache = nil
	}
	if cache != nil {
		if body, ok := cache.get(u); ok {
			if info != nil {
				info.FromCache = true
			}
			return decodeInto(body, out)
		}
	}

	var lastErr error
	internalRetried := false
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			delay := c.retryDelay(attempt, lastErr)
			if err := sleep(ctx, delay); err != nil {
				return err
			}
		}
		body, status, hdr, err := c.doOnce(ctx, u, info)
		if err != nil {
			lastErr = err
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || AsAPIError(err) != nil {
				return err
			}
		} else {
			apiErr := checkEnvelope(body, status, hdr)
			if apiErr == nil {
				if err := decodeInto(body, out); err != nil {
					return err
				}
				if cache != nil {
					cache.set(u, body)
				}
				return nil
			}
			lastErr = apiErr
			if !apiErr.retryable() || (apiErr.IsInternal() && internalRetried) {
				return apiErr
			}
			internalRetried = internalRetried || apiErr.IsInternal()
		}
		if attempt >= c.retry.MaxRetries {
			return lastErr
		}
	}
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
	req.Header.Set("User-Agent", c.userAgent)
	if c.apiKey != "" {
		req.Header.Set("CB-API-KEY", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("coinboss: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if c.limiter != nil {
		c.limiter.update(resp.Header)
	}
	if info != nil {
		fillCallInfo(info, resp.Header)
	}
	const maxBodySize = 64 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodySize+1))
	if err != nil {
		return nil, resp.StatusCode, resp.Header, fmt.Errorf("coinboss: read body: %w", err)
	}
	if len(body) > maxBodySize {
		return nil, resp.StatusCode, resp.Header, &APIError{
			Code: ErrCodeRequestFailed, HTTPStatus: resp.StatusCode,
			Message: "response body exceeds 64 MiB", RequestID: resp.Header.Get("X-Request-Id"),
		}
	}
	return body, resp.StatusCode, resp.Header, nil
}

// checkEnvelope checks the HTTP status and the optional success flag.
func checkEnvelope(body []byte, status int, hdr http.Header) *APIError {
	var env envelope
	jsonErr := json.Unmarshal(body, &env)
	if jsonErr == nil && bytes.Equal(bytes.TrimSpace(body), []byte("null")) {
		jsonErr = errors.New("expected a JSON object")
	}
	successStatus := status >= 200 && status < 300
	if successStatus && jsonErr == nil && (env.Success == nil || *env.Success) {
		return nil
	}

	code := codeForStatus(status)
	var message string
	if !successStatus {
		message = http.StatusText(status)
	}
	if jsonErr != nil {
		message = fmt.Sprintf("invalid JSON response: %v", jsonErr)
		if successStatus {
			code = ErrCodeInternal
		}
	} else {
		if env.Code != "" {
			code = env.Code
		}
		if env.Error != "" {
			message = env.Error
		}
	}
	ae := &APIError{
		Code:       code,
		HTTPStatus: status,
		Message:    message,
		RequestID:  env.RequestID,
		Param:      env.Param,
	}
	if ae.RequestID == "" {
		ae.RequestID = hdr.Get("X-Request-Id")
	}
	if code == ErrCodeRateLimited {
		ae.RetryAfter = retryAfterSeconds(hdr.Get("Retry-After"), time.Now())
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
	case 502, 504:
		return ErrCodeUpstreamFailed
	case 501, 503:
		return ErrCodeUnavailable
	}
	return ErrCodeRequestFailed
}

func retryAfterSeconds(value string, now time.Time) float64 {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseFloat(value, 64); err == nil && seconds >= 0 && !math.IsInf(seconds, 0) {
		return seconds
	}
	if date, err := http.ParseTime(value); err == nil {
		return max(0, date.Sub(now).Seconds())
	}
	return 0
}

// retryDelay computes the sleep before the next attempt: exponential
// backoff with jitter, overridden by Retry-After on 429 responses.
func (c *Client) retryDelay(attempt int, lastErr error) time.Duration {
	if ae, ok := lastErr.(*APIError); ok && ae.Code == ErrCodeRateLimited && ae.RetryAfter > 0 {
		delay := durationFromFloat(ae.RetryAfter * float64(time.Second))
		return delay + min(jitter(c.retry.BaseDelay, c.retry.Jitter), math.MaxInt64-delay)
	}
	d := float64(c.retry.BaseDelay) * math.Pow(2, float64(attempt-1))
	if d > float64(c.retry.MaxDelay) {
		d = float64(c.retry.MaxDelay)
	}
	delay := durationFromFloat(d)
	return delay + min(jitter(delay, c.retry.Jitter), math.MaxInt64-delay)
}

func jitter(base time.Duration, frac float64) time.Duration {
	if !(frac > 0) || math.IsInf(frac, 0) {
		return 0
	}
	return durationFromFloat(rand.Float64() * frac * float64(base))
}

func durationFromFloat(ns float64) time.Duration {
	if ns >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return time.Duration(ns)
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
	limit, _ := strconv.Atoi(hdr.Get("X-RateLimit-Limit"))
	remaining, _ := strconv.Atoi(hdr.Get("X-RateLimit-Remaining"))
	reset, _ := strconv.ParseInt(hdr.Get("X-RateLimit-Reset"), 10, 64)
	*info = CallInfo{
		RequestID:          hdr.Get("X-Request-Id"),
		RateLimitLimit:     limit,
		RateLimitRemaining: remaining,
		RateLimitReset:     reset,
		CacheStatus:        hdr.Get("X-Cache"),
	}
}
