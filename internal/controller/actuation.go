package controller

import (
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
)

// bucket is the actuation token bucket (N3): every Tier-1 launch and drain
// consumes a token, so recovery after a drought is a ramp, never a herd
// (ice_windup: recovery launch rate ≤ token bucket).
type bucket struct {
	clk          clock.Clock
	base         float64
	capacity     float64
	refillPerSec float64
	tokens       float64
	last         time.Time
}

func newBucket(clk clock.Clock, capacity int, refillPerMin float64) *bucket {
	return &bucket{
		clk:          clk,
		base:         float64(capacity),
		capacity:     float64(capacity),
		refillPerSec: refillPerMin / 60,
		tokens:       float64(capacity),
		last:         clk.Now(),
	}
}

// scaleCapacity tracks the bucket ceiling to max(base, dynamic) and credits
// tokens for genuine ceiling growth. The credit is what separates a
// legitimate Monday scale-out (demand grew → capacity grew → spend it once)
// from a thundering herd (demand flat → re-placements pay from the refill
// drip only). The order book separately caps every ask at the inventory
// gap, so the bucket's whole job is pacing churn (N3, I3).
func (b *bucket) scaleCapacity(dynamic float64) {
	c := b.base
	if dynamic > c {
		c = dynamic
	}
	if c > b.capacity {
		b.tokens += c - b.capacity
	}
	b.capacity = c
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}
}

func (b *bucket) refill() {
	now := b.clk.Now()
	b.tokens += now.Sub(b.last).Seconds() * b.refillPerSec
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}
	b.last = now
}

// take consumes up to n tokens and returns how many it got.
func (b *bucket) take(n int) int {
	b.refill()
	got := n
	if float64(got) > b.tokens {
		got = int(b.tokens)
	}
	if got < 0 {
		got = 0
	}
	b.tokens -= float64(got)
	return got
}

// breaker is a per-(instance type, zone) circuit breaker (N4): repeated
// provider failures open it; while open, the fallback chain skips the rung
// within the same decision instead of stalling behind it.
type breaker struct {
	clk       clock.Clock
	threshold int
	hold      time.Duration
	failures  int
	openUntil time.Time
}

func newBreaker(clk clock.Clock, threshold int, hold time.Duration) *breaker {
	return &breaker{clk: clk, threshold: threshold, hold: hold}
}

// allow reports whether the rung may be tried now.
func (b *breaker) allow() bool {
	return !b.clk.Now().Before(b.openUntil)
}

// fail records a provider failure; at threshold the breaker opens.
func (b *breaker) fail() {
	b.failures++
	if b.failures >= b.threshold {
		b.openUntil = b.clk.Now().Add(b.hold)
		b.failures = 0
	}
}

// ok records a success, closing the breaker's memory.
func (b *breaker) ok() {
	b.failures = 0
	b.openUntil = time.Time{}
}
