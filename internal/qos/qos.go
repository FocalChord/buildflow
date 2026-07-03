// Package qos implements fairness lanes (feature 10, N7): per-tenant token
// buckets meter burst draw on warm inventory, so one tenant's 3,000-step
// wave consumes its own headroom, not the platform's. Priority is a
// property of the step (interactive > scheduled, handled in the placer);
// this package only answers "may this tenant claim another warm slot right
// now, during contention?".
package qos

import (
	"sort"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// Meter is a per-tenant token-bucket admission gate; it implements the
// placer's GateKeeper. Not safe for concurrent use (control loop owned, I6).
type Meter struct {
	clk clock.Clock
	// burst is the bucket capacity: how far a tenant may run ahead of its
	// sustained rate during contention.
	burst float64
	// refillPerSec restores credits continuously.
	refillPerSec float64
	buckets      map[core.TenantID]*bucket
}

type bucket struct {
	tokens float64
	last   time.Time
}

// New returns a meter granting each tenant `burst` credits refilled at
// `refillPerMinute`. Both derive from the platform posture (N8), not
// per-tenant negotiation ("priority is a property of the step, not the
// tenant's negotiating skill").
func New(clk clock.Clock, burst float64, refillPerMinute float64) *Meter {
	return &Meter{
		clk:          clk,
		burst:        burst,
		refillPerSec: refillPerMinute / 60,
		buckets:      make(map[core.TenantID]*bucket),
	}
}

// Admit consumes one credit for the tenant if available. Called by the
// placer only during contention: with free capacity, nobody is metered.
func (m *Meter) Admit(t core.TenantID) bool {
	now := m.clk.Now()
	b, ok := m.buckets[t]
	if !ok {
		b = &bucket{tokens: m.burst, last: now}
		m.buckets[t] = b
	}
	b.tokens += now.Sub(b.last).Seconds() * m.refillPerSec
	if b.tokens > m.burst {
		b.tokens = m.burst
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Tick prunes buckets that have refilled to capacity — an idle tenant costs
// no memory (soak_week: bounded state).
func (m *Meter) Tick() {
	now := m.clk.Now()
	var drop []core.TenantID
	for t, b := range m.buckets {
		if b.tokens+now.Sub(b.last).Seconds()*m.refillPerSec >= m.burst {
			drop = append(drop, t)
		}
	}
	sort.Slice(drop, func(i, j int) bool { return drop[i] < drop[j] })
	for _, t := range drop {
		delete(m.buckets, t)
	}
}

// Tenants reports how many tenants are currently metered (metrics).
func (m *Meter) Tenants() int { return len(m.buckets) }
