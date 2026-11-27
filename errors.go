package coinboss

import (
	"errors"
	"fmt"
)

// ErrorCode is a stable machine-readable CoinBoss API error code, as
// documented at https://www.coinboss.com/api-docs/errors.
type ErrorCode string

// CoinBoss API error codes.
const (
	// ErrCodeInvalidParam — a required parameter is missing or a value is
	// not accepted (HTTP 400). Do not retry unchanged; fix the request.
	ErrCodeInvalidParam ErrorCode = "INVALID_PARAM"
	// ErrCodeUnauthorized — the CB-API-KEY header was sent but the key is
	// unknown or revoked (HTTP 401). Do not retry.
	ErrCodeUnauthorized ErrorCode = "UNAUTHORIZED"
	// ErrCodeForbidden — the route is not part of the public API (HTTP 403).
	// Do not retry.
	ErrCodeForbidden ErrorCode = "FORBIDDEN"
	// ErrCodeNotFound — unknown route, or the requested coin, exchange or
	// fund does not exist (HTTP 404). Do not retry.
	ErrCodeNotFound ErrorCode = "NOT_FOUND"
	// ErrCodeRateLimited — more requests than the per-minute limit
	// (HTTP 429). Wait for Retry-After, then retry with backoff.
	ErrCodeRateLimited ErrorCode = "RATE_LIMITED"
	// ErrCodeInternal — unexpected server error (HTTP 500). Retry once
	// after a few seconds; quote RequestID when reporting it.
	ErrCodeInternal ErrorCode = "INTERNAL"
	// ErrCodeUpstreamFailed — the data source behind the endpoint did not
	// answer in time (HTTP 503). Retry with backoff.
	ErrCodeUpstreamFailed ErrorCode = "UPSTREAM_FAILED"
	// ErrCodeUnavailable — the dataset is not ready (cache warm-up) or has
	// no lawful public source (HTTP 501/503). Retry later.
	ErrCodeUnavailable ErrorCode = "UNAVAILABLE"
	// ErrCodeRequestFailed — legacy endpoints may return HTTP 200 with
	// {"success": false, "code": "REQUEST_FAILED"}. The client always
	// checks the success flag, not only the HTTP status.
	ErrCodeRequestFailed ErrorCode = "REQUEST_FAILED"
)

// APIError is the typed error returned for every CoinBoss API failure,
// including legacy HTTP 200 responses with {"success": false}.
//
// The shape returned by the API is:
//
//	{"success": false, "code": "<CODE>", "error": "<message>",
//	 "request_id": "cb-...", "param": "<optional>"}
type APIError struct {
	// Code is the stable CoinBoss error code.
	Code ErrorCode `json:"code"`
	// HTTPStatus is the HTTP status code of the response (0 when the
	// request failed before a response was received).
	HTTPStatus int `json:"-"`
	// Message is the English error message returned by the API.
	Message string `json:"error"`
	// RequestID is the X-Request-Id of the failed call; quote it when
	// reporting bugs to CoinBoss.
	RequestID string `json:"request_id"`
	// Param names the offending parameter for INVALID_PARAM errors.
	Param string `json:"param"`
	// RetryAfter is set on RATE_LIMITED errors when the server sends a
	// Retry-After header (seconds to wait before retrying).
	RetryAfter float64 `json:"-"`
}

// Error implements the error interface.
func (e *APIError) Error() string {
	s := fmt.Sprintf("coinboss: %s", e.Code)
	if e.Param != "" {
		s += fmt.Sprintf(" (param %q)", e.Param)
	}
	if e.Message != "" {
		s += ": " + e.Message
	}
	if e.RequestID != "" {
		s += fmt.Sprintf(" [request_id=%s]", e.RequestID)
	}
	return s
}

// IsCode reports whether err is an *APIError with the given code.
func (e *APIError) IsCode(code ErrorCode) bool { return e != nil && e.Code == code }

// IsRateLimit reports whether the error is a 429 RATE_LIMITED error.
func (e *APIError) IsRateLimit() bool { return e.IsCode(ErrCodeRateLimited) }

// IsNotFound reports whether the error is a 404 NOT_FOUND error.
func (e *APIError) IsNotFound() bool { return e.IsCode(ErrCodeNotFound) }

// IsInvalidParam reports whether the error is a 400 INVALID_PARAM error.
func (e *APIError) IsInvalidParam() bool { return e.IsCode(ErrCodeInvalidParam) }

// IsUnauthorized reports whether the error is a 401 UNAUTHORIZED error.
func (e *APIError) IsUnauthorized() bool { return e.IsCode(ErrCodeUnauthorized) }

// IsForbidden reports whether the error is a 403 FORBIDDEN error.
func (e *APIError) IsForbidden() bool { return e.IsCode(ErrCodeForbidden) }

// IsInternal reports whether the error is a 500 INTERNAL error.
func (e *APIError) IsInternal() bool { return e.IsCode(ErrCodeInternal) }

// IsUpstreamFailed reports whether the error is a 503 UPSTREAM_FAILED error.
func (e *APIError) IsUpstreamFailed() bool { return e.IsCode(ErrCodeUpstreamFailed) }

// IsUnavailable reports whether the error is a 501/503 UNAVAILABLE error.
func (e *APIError) IsUnavailable() bool { return e.IsCode(ErrCodeUnavailable) }

// IsRequestFailed reports whether the error is a legacy REQUEST_FAILED
// error (HTTP 200 with {"success": false}).
func (e *APIError) IsRequestFailed() bool { return e.IsCode(ErrCodeRequestFailed) }

// retryable reports whether this error is worth retrying per
// https://www.coinboss.com/api-docs/errors.
func (e *APIError) retryable() bool {
	if e.HTTPStatus >= 400 && e.HTTPStatus < 500 && e.HTTPStatus != 429 {
		return false
	}
	switch e.Code {
	case ErrCodeRateLimited, ErrCodeInternal, ErrCodeUpstreamFailed, ErrCodeUnavailable:
		return true
	}
	return false
}

// AsAPIError unwraps err into an *APIError, returning nil when err is not an
// API error.
func AsAPIError(err error) *APIError {
	var ae *APIError
	if errors.As(err, &ae) {
		return ae
	}
	return nil
}

// errParam is returned when a required client-side parameter is missing.
type errParam struct{ name string }

func (e *errParam) Error() string {
	return fmt.Sprintf("coinboss: required parameter %q is empty or missing", e.name)
}

// newParamError wraps the required-parameter validation error.
func newParamError(name string) error { return &errParam{name: name} }
