package ws

import (
	"sync"
	"time"
)

// TokenBucket implements a lightweight per-connection token bucket rate limiter.
// If rps <= 0 or burst <= 0, rate limiting is disabled and Allow always returns true.
type TokenBucket struct {
	mu         sync.Mutex
	rps        float64
	burst      float64
	tokens     float64
	lastRefill time.Time
	now        func() time.Time
}

// NewTokenBucket creates a TokenBucket starting with a full burst of tokens.
// Passing rps <= 0 or burst <= 0 disables rate limiting (Allow always returns true).
func NewTokenBucket(rps float64, burst int) *TokenBucket {
	return NewTokenBucketWithClock(rps, burst, time.Now)
}

// NewTokenBucketWithClock creates a TokenBucket using an injectable clock for deterministic tests.
func NewTokenBucketWithClock(rps float64, burst int, nowFn func() time.Time) *TokenBucket {
	if nowFn == nil {
		nowFn = time.Now
	}
	b := float64(burst)
	return &TokenBucket{
		rps:        rps,
		burst:      b,
		tokens:     b,
		lastRefill: nowFn(),
		now:        nowFn,
	}
}

// Allow consumes one token if available and returns true; otherwise returns false.
func (tb *TokenBucket) Allow() bool {
	if tb == nil || tb.rps <= 0 || tb.burst <= 0 {
		return true
	}

	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := tb.now()
	if elapsed := now.Sub(tb.lastRefill).Seconds(); elapsed > 0 {
		tb.tokens += elapsed * tb.rps
		if tb.tokens > tb.burst {
			tb.tokens = tb.burst
		}
		tb.lastRefill = now
	}

	if tb.tokens < 1.0 {
		return false
	}
	tb.tokens -= 1.0
	return true
}
