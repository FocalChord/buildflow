// Package clock defines the time port. Control logic never calls time.Now or
// time.Sleep directly (N9: time is virtual); it consumes a Clock. The real
// implementation wraps the system clock; the Wind Tunnel supplies a virtual
// clock advanced by the discrete-event engine.
package clock

import (
	"sync"
	"time"
)

// Clock is the read side of time. Implementations must be safe for concurrent use.
type Clock interface {
	// Now returns the current instant on this clock.
	Now() time.Time
}

// System is the wall clock used by real deployments.
type System struct{}

// Now implements Clock using the system wall clock.
func (System) Now() time.Time { return time.Now() }

// Virtual is a manually advanced clock for deterministic simulation (N9).
// The discrete-event engine advances it single-threaded — that is what
// makes runs reproducible — but reads are mutex-guarded so components that
// legitimately run goroutines against a virtual clock (shadow-mode tests,
// concurrent recorders) stay race-free.
type Virtual struct {
	mu  sync.Mutex
	now time.Time
}

// NewVirtual returns a Virtual clock set to start.
func NewVirtual(start time.Time) *Virtual { return &Virtual{now: start} }

// Now implements Clock.
func (v *Virtual) Now() time.Time {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.now
}

// Advance moves the clock forward by d. It panics if d is negative: virtual
// time, like real time, never runs backwards, and a negative advance is
// always a scheduling bug.
func (v *Virtual) Advance(d time.Duration) {
	if d < 0 {
		panic("clock: negative advance")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.now = v.now.Add(d)
}

// Set jumps the clock to t. It panics if t precedes the current instant.
func (v *Virtual) Set(t time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if t.Before(v.now) {
		panic("clock: time moved backwards")
	}
	v.now = t
}
