package coinboss

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// rateLimiter is a token-bucket limiter that also self-adjusts from the
// X-RateLimit-Remaining / X-RateLimit-Reset response headers.
type rateLimiter struct {
	mu       sync.Mutex
	rate     float64 // tokens per second
	capacity float64
	tokens   float64
	last     time.Time
	// blockUntil, when set, forces a wait until the server window resets.
	blockUntil time.Time
}

// newRateLimiter allows n requests per interval. The burst capacity is
// capped at n/6 (at least 1, at most 100) so a cold client cannot dump the
// whole minute quota at once.
func newRateLimiter(n int, interval time.Duration) *rateLimiter {
	if n <= 0 || interval <= 0 {
		return nil
	}
	rate := float64(n) / interval.Seconds()
	cap := float64(n) / 6
	if cap < 1 {
		cap = 1
	}
	if cap > 100 {
		cap = 100
	}
	return &rateLimiter{
		rate:     rate,
		capacity: cap,
		tokens:   cap,
		last:     time.Now(),
	}
}

// wait blocks until a token is available or ctx is done.
func (l *rateLimiter) wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		l.mu.Lock()
		now := time.Now()
		if now.Before(l.blockUntil) {
			d := l.blockUntil.Sub(now)
			l.mu.Unlock()
			if err := sleep(ctx, d); err != nil {
				return err
			}
			continue
		}
		elapsed := now.Sub(l.last).Seconds()
		l.last = now
		l.tokens += elapsed * l.rate
		if l.tokens > l.capacity {
			l.tokens = l.capacity
		}
		if l.tokens >= 1 {
			l.tokens--
			l.mu.Unlock()
			return nil
		}
		// sleep until the next token
		need := (1 - l.tokens) / l.rate
		l.mu.Unlock()
		if err := sleep(ctx, time.Duration(need*float64(time.Second))); err != nil {
			return err
		}
	}
}

// update adjusts the bucket from response headers: when the server says
// the window is exhausted, the limiter pauses until X-RateLimit-Reset.
func (l *rateLimiter) update(hdr http.Header) {
	rem := hdr.Get("X-RateLimit-Remaining")
	if rem == "" {
		return
	}
	remaining, err := strconv.Atoi(rem)
	if err != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if remaining <= 0 {
		if rst := hdr.Get("X-RateLimit-Reset"); rst != "" {
			if ts, err := strconv.ParseInt(rst, 10, 64); err == nil {
				resetAt := time.Unix(ts, 0)
				if resetAt.After(time.Now()) && resetAt.After(l.blockUntil) {
					l.blockUntil = resetAt
				}
			}
		}
		l.tokens = 0
		return
	}
	// Keep the local bucket honest: never hold more tokens than the
	// server reports remaining in the window.
	if float64(remaining) < l.tokens {
		l.tokens = float64(remaining)
	}
}
