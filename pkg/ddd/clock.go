package ddd

import (
	"sync"
	"time"
)

// Clock abstracts time retrieval to keep domain logic deterministic and testable.
type Clock interface {
	Now() time.Time
}

// SystemClock returns the current wall-clock time in UTC.
type SystemClock struct{}

// Now returns time.Now().UTC().
func (SystemClock) Now() time.Time {
	return time.Now().UTC()
}

// FixedClock is a thread-safe controllable Clock implementation for deterministic tests.
type FixedClock struct {
	mu  sync.RWMutex
	now time.Time
}

// NewFixedClock constructs a FixedClock initialized to t in UTC.
func NewFixedClock(t time.Time) *FixedClock {
	return &FixedClock{now: t.UTC()}
}

// Now returns the current fixed timestamp.
func (c *FixedClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

// Set replaces the fixed timestamp with t in UTC.
func (c *FixedClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}

// Advance moves the fixed timestamp forward (or backward) by d.
func (c *FixedClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}
