package coinboss

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// testServer routes each request path to a canned body/status.
type testServer struct {
	srv      *httptest.Server
	requests int32
	lastQ    url.Values
	lastPath string
	handler  http.HandlerFunc
}

func newTestServer(t *testing.T, handler http.HandlerFunc) *testServer {
	ts := &testServer{handler: handler}
	ts.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&ts.requests, 1)
		ts.lastQ = r.URL.Query()
		ts.lastPath = r.URL.EscapedPath()
		handler(w, r)
	}))
	t.Cleanup(ts.srv.Close)
	return ts
}

func testClient(t *testing.T, ts *testServer, opts ...Option) *Client {
	opts = append([]Option{WithBaseURL(ts.srv.URL), WithRateLimit(0, 0)}, opts...)
	c := NewClient(opts...)
	t.Cleanup(func() { c.Close() })
	return c
}

func okJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestEnvelopeSuccess(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-Id", "cb-test-1")
		w.Header().Set("X-RateLimit-Limit", "1200")
		w.Header().Set("X-RateLimit-Remaining", "1199")
		w.Header().Set("X-RateLimit-Reset", "1795800000")
		w.Header().Set("X-Cache", "MISS")
		_, _ = w.Write([]byte(`{"success":true,"data":[{"x":1}]}`))
	})
	c := testClient(t, ts)

	var info CallInfo
	ctx := ContextWithCallInfo(context.Background(), &info)
	var out struct {
		Data []struct {
			X int `json:"x"`
		} `json:"data"`
	}
	if err := c.get(ctx, "/api/test", nil, &out); err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(out.Data) != 1 || out.Data[0].X != 1 {
		t.Fatalf("bad decode: %+v", out)
	}
	if info.RequestID != "cb-test-1" || info.RateLimitLimit != 1200 ||
		info.RateLimitRemaining != 1199 || info.RateLimitReset != 1795800000 ||
		info.CacheStatus != "MISS" || info.FromCache {
		t.Fatalf("bad call info: %+v", info)
	}
}

func TestRequestFailedOnHTTP200(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":false,"code":"REQUEST_FAILED","error":"boom","request_id":"cb-err-1"}`))
	})
	c := testClient(t, ts)

	var out map[string]any
	err := c.get(context.Background(), "/api/test", nil, &out)
	if err == nil {
		t.Fatal("expected error")
	}
	ae := AsAPIError(err)
	if ae == nil || !ae.IsRequestFailed() || ae.RequestID != "cb-err-1" {
		t.Fatalf("bad error: %v", err)
	}
}

func TestNoEnvelopeHealthStyle(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","time":1795768631380}`))
	})
	c := testClient(t, ts)

	var out MetaHealthResponse
	if err := c.get(context.Background(), "/api/health", nil, &out); err != nil {
		t.Fatalf("health-style body must pass: %v", err)
	}
	if out.Status != "ok" || out.Time != 1795768631380 {
		t.Fatalf("bad decode: %+v", out)
	}
}

func TestErrorCodes(t *testing.T) {
	cases := []struct {
		status int
		code   ErrorCode
		check  func(*APIError) bool
	}{
		{400, ErrCodeInvalidParam, (*APIError).IsInvalidParam},
		{401, ErrCodeUnauthorized, (*APIError).IsUnauthorized},
		{403, ErrCodeForbidden, (*APIError).IsForbidden},
		{404, ErrCodeNotFound, (*APIError).IsNotFound},
		{500, ErrCodeInternal, (*APIError).IsInternal},
		{503, ErrCodeUpstreamFailed, (*APIError).IsUpstreamFailed},
		{501, ErrCodeUnavailable, (*APIError).IsUnavailable},
	}
	for _, tc := range cases {
		t.Run(string(tc.code), func(t *testing.T) {
			ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Request-Id", "cb-e")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"success":false,"code":"` + string(tc.code) + `","error":"x","param":"coin"}`))
			})
			c := NewClient(WithBaseURL(ts.srv.URL), WithRateLimit(0, 0),
				WithRetry(RetryConfig{MaxRetries: 0}))
			defer c.Close()

			var out map[string]any
			err := c.get(context.Background(), "/api/x", nil, &out)
			ae := AsAPIError(err)
			if ae == nil {
				t.Fatalf("expected APIError, got %v", err)
			}
			if ae.Code != tc.code || ae.HTTPStatus != tc.status || ae.Param != "coin" || ae.RequestID != "cb-e" {
				t.Fatalf("bad api error: %+v", ae)
			}
			if !tc.check(ae) {
				t.Fatalf("helper check failed for %s", tc.code)
			}
			// 4xx must not retry (except 429); 5xx would retry — here
			// MaxRetries=0 so exactly one request either way.
			if got := atomic.LoadInt32(&ts.requests); got != 1 {
				t.Fatalf("requests=%d, want 1", got)
			}
		})
	}
}

func TestNoRetryOn4xx(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
		_, _ = w.Write([]byte(`{"success":false,"code":"NOT_FOUND","error":"x"}`))
	})
	c := NewClient(WithBaseURL(ts.srv.URL), WithRateLimit(0, 0),
		WithRetry(RetryConfig{MaxRetries: 5, BaseDelay: time.Millisecond}))
	defer c.Close()

	var out map[string]any
	_ = c.get(context.Background(), "/api/x", nil, &out)
	if got := atomic.LoadInt32(&ts.requests); got != 1 {
		t.Fatalf("requests=%d, want 1 (no retry on 404)", got)
	}
}

func TestRetryRateLimitedHonoursRetryAfter(t *testing.T) {
	var calls int32
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(429)
			_, _ = w.Write([]byte(`{"success":false,"code":"RATE_LIMITED","error":"slow down"}`))
			return
		}
		_, _ = w.Write([]byte(`{"success":true,"data":1}`))
	})
	c := NewClient(WithBaseURL(ts.srv.URL), WithRateLimit(0, 0),
		WithRetry(RetryConfig{MaxRetries: 2, BaseDelay: time.Millisecond}))
	defer c.Close()

	var out map[string]any
	if err := c.get(context.Background(), "/api/x", nil, &out); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got := atomic.LoadInt32(&ts.requests); got != 2 {
		t.Fatalf("requests=%d, want 2", got)
	}
}

func TestRetryUpstreamAndUnavailable(t *testing.T) {
	for _, tc := range []struct {
		code    ErrorCode
		status  int
		failFor int32
	}{
		{ErrCodeUpstreamFailed, 503, 2},
		{ErrCodeUnavailable, 503, 2},
		{ErrCodeInternal, 500, 1}, // INTERNAL is retried at most once
	} {
		var calls int32
		failFor := tc.failFor
		ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			if atomic.AddInt32(&calls, 1) <= failFor {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"success":false,"code":"` + string(tc.code) + `"}`))
				return
			}
			_, _ = w.Write([]byte(`{"success":true}`))
		})
		c := NewClient(WithBaseURL(ts.srv.URL), WithRateLimit(0, 0),
			WithRetry(RetryConfig{MaxRetries: 3, BaseDelay: time.Millisecond}))
		var out map[string]any
		if err := c.get(context.Background(), "/api/x", nil, &out); err != nil {
			t.Fatalf("%s: %v", tc.code, err)
		}
		if got := atomic.LoadInt32(&calls); got != failFor+1 {
			t.Fatalf("%s: requests=%d, want %d", tc.code, got, failFor+1)
		}
		c.Close()
	}
}

func TestRetryInternalAtMostOnce(t *testing.T) {
	var calls int32
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(500)
		_, _ = w.Write([]byte(`{"success":false,"code":"INTERNAL"}`))
	})
	c := NewClient(WithBaseURL(ts.srv.URL), WithRateLimit(0, 0),
		WithRetry(RetryConfig{MaxRetries: 5, BaseDelay: time.Millisecond}))
	defer c.Close()
	var out map[string]any
	if err := c.get(context.Background(), "/api/x", nil, &out); err == nil {
		t.Fatal("expected error")
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("INTERNAL retried %d times, want exactly 1 retry", got-1)
	}
}

func TestRetryExhaustionReturnsLastError(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(503)
		_, _ = w.Write([]byte(`{"success":false,"code":"UPSTREAM_FAILED","request_id":"cb-up"}`))
	})
	c := NewClient(WithBaseURL(ts.srv.URL), WithRateLimit(0, 0),
		WithRetry(RetryConfig{MaxRetries: 2, BaseDelay: time.Millisecond}))
	defer c.Close()
	var out map[string]any
	err := c.get(context.Background(), "/api/x", nil, &out)
	ae := AsAPIError(err)
	if ae == nil || ae.Code != ErrCodeUpstreamFailed {
		t.Fatalf("want UPSTREAM_FAILED, got %v", err)
	}
	if got := atomic.LoadInt32(&ts.requests); got != 3 {
		t.Fatalf("requests=%d, want 3", got)
	}
}

func TestContextCancel(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
		_, _ = w.Write([]byte(`{"success":true}`))
	})
	c := testClient(t, ts)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var out map[string]any
	err := c.get(ctx, "/api/x", nil, &out)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline error, got %v", err)
	}
}

func TestHeadersSent(t *testing.T) {
	var gotKey, gotUA string
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("CB-API-KEY")
		gotUA = r.Header.Get("User-Agent")
		_, _ = w.Write([]byte(`{"success":true}`))
	})
	c := testClient(t, ts, WithAPIKey("k-1"), WithUserAgent("ua/1.0"))
	var out map[string]any
	_ = c.get(context.Background(), "/api/x", nil, &out)
	if gotKey != "k-1" || gotUA != "ua/1.0" {
		t.Fatalf("headers: key=%q ua=%q", gotKey, gotUA)
	}
}

func TestCacheServesSecondCall(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true,"v":42}`))
	})
	c := testClient(t, ts, WithCache(time.Minute))

	var info CallInfo
	ctx := ContextWithCallInfo(context.Background(), &info)
	var out struct {
		V int `json:"v"`
	}
	if err := c.get(ctx, "/api/x", nil, &out); err != nil {
		t.Fatal(err)
	}
	if info.FromCache {
		t.Fatal("first call must not be from cache")
	}
	info = CallInfo{}
	if err := c.get(ctx, "/api/x", nil, &out); err != nil {
		t.Fatal(err)
	}
	if !info.FromCache {
		t.Fatal("second call must be from cache")
	}
	if out.V != 42 {
		t.Fatalf("bad value: %+v", out)
	}
	if got := atomic.LoadInt32(&ts.requests); got != 1 {
		t.Fatalf("requests=%d, want 1", got)
	}
}

func TestEncodeQuery(t *testing.T) {
	type p struct {
		Coin   string  `url:"coin"`
		Limit  int64   `url:"limit"`
		Min    float64 `url:"min"`
		Flag   bool    `url:"flag"`
		Skip   string  `url:"skip"`
		Unused string  `url:"-"`
		hidden string  `url:"hidden"`
	}
	q, err := encodeQuery(&p{Coin: "BTC", Limit: 10, Min: 0.5, Flag: true})
	if err != nil {
		t.Fatal(err)
	}
	if q.Get("coin") != "BTC" || q.Get("limit") != "10" || q.Get("min") != "0.5" || q.Get("flag") != "true" {
		t.Fatalf("bad query: %v", q)
	}
	if q.Has("skip") || q.Has("hidden") || q.Has("Unused") {
		t.Fatalf("zero/hidden fields must be skipped: %v", q)
	}
	// nil params
	q, err = encodeQuery(nil)
	if err != nil || len(q) != 0 {
		t.Fatalf("nil params: %v %v", q, err)
	}
}

func TestRateLimiterBlocksAndRefills(t *testing.T) {
	l := newRateLimiter(60, time.Minute) // 1 req/s
	start := time.Now()
	for i := 0; i < 12; i++ { // burst cap = 10
		if err := l.wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if time.Since(start) < 900*time.Millisecond {
		t.Fatal("limiter did not throttle the burst beyond capacity")
	}
}

func TestRateLimiterHonoursRemaining(t *testing.T) {
	l := newRateLimiter(1200, time.Minute)
	hdr := http.Header{}
	hdr.Set("X-RateLimit-Remaining", "0")
	hdr.Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(80*time.Millisecond).Unix(), 10))
	l.update(hdr)
	// first call after drain should wait ~until reset
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := l.wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestAPIErrorHelpers(t *testing.T) {
	e := &APIError{Code: ErrCodeRateLimited, Message: "x", RequestID: "cb-1", Param: "limit"}
	if !e.IsRateLimit() || e.IsNotFound() || !e.retryable() {
		t.Fatal("helper mismatch")
	}
	var err error = e
	if AsAPIError(err) != e {
		t.Fatal("AsAPIError")
	}
	if got := e.Error(); got == "" {
		t.Fatal("empty Error()")
	}
	if newParamError("coin").Error() == "" {
		t.Fatal("param error")
	}
}
