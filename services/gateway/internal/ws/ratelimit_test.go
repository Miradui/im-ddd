package ws

import (
	"sync"
	"testing"
	"time"
)

func TestTokenBucket_BurstAndRefill(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tb := NewTokenBucketWithClock(10, 3, func() time.Time { return now })

	// Initial burst of 3 should succeed immediately.
	for i := 0; i < 3; i++ {
		if !tb.Allow() {
			t.Fatalf("burst request %d unexpectedly rejected", i+1)
		}
	}
	// 4th request at same instant must be rejected.
	if tb.Allow() {
		t.Fatal("expected 4th request without refill to be rejected")
	}

	// Advance 50ms at 10 rps -> 0.5 tokens, still not enough for 1 request.
	now = now.Add(50 * time.Millisecond)
	if tb.Allow() {
		t.Fatal("expected request with 0.5 tokens to be rejected")
	}

	// Advance another 50ms -> total 100ms = 1.0 token.
	now = now.Add(50 * time.Millisecond)
	if !tb.Allow() {
		t.Fatal("expected request after 100ms refill to succeed")
	}
	if tb.Allow() {
		t.Fatal("expected immediate follow-up request to be rejected")
	}

	// Advance 10 seconds -> capped at burst (3).
	now = now.Add(10 * time.Second)
	for i := 0; i < 3; i++ {
		if !tb.Allow() {
			t.Fatalf("post-refill burst %d unexpectedly rejected", i+1)
		}
	}
	if tb.Allow() {
		t.Fatal("expected tokens to be capped at burst=3")
	}
}

func TestTokenBucket_DisabledAllowsAll(t *testing.T) {
	cases := []*TokenBucket{
		nil,
		NewTokenBucket(0, 10),
		NewTokenBucket(-5, 10),
		NewTokenBucket(10, 0),
		NewTokenBucket(10, -1),
	}
	for idx, tb := range cases {
		for i := 0; i < 20; i++ {
			if !tb.Allow() {
				t.Fatalf("case %d iter %d: disabled limiter rejected request", idx, i)
			}
		}
	}
}

func TestTokenBucket_ConcurrentSafe(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tb := NewTokenBucketWithClock(10, 50, func() time.Time { return now })

	var allowed int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var local int64
			for i := 0; i < 10; i++ {
				if tb.Allow() {
					local++
				}
			}
			mu.Lock()
			allowed += local
			mu.Unlock()
		}()
	}
	wg.Wait()

	if allowed != 50 {
		t.Fatalf("expected exactly 50 tokens granted concurrently, got %d", allowed)
	}
}
