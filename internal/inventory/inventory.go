// Package inventory implements the Warm Inventory Manager (feature 4, F3):
// standby capacity per pool is a stochastic inventory position sized by the
// newsvendor fractile the class SLO implies, never a utilization threshold
// (Appendix A: taint bands are obsolete). Scale-down is asymmetric and
// hysteretic by construction (N3): targets rise instantly and decay slowly.
package inventory

import (
	"math"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// Tuning is the derived (never hand-tuned, N8) control surface for a pool.
// config.Derive computes it from the class SLO and budget posture; the
// defaults here are the balanced posture.
type Tuning struct {
	// Fractile is the newsvendor critical fractile q = Cu/(Cu+Co):
	// understock costs developer-minutes, overstock costs machine-minutes.
	Fractile float64
	// HysteresisBand: shrink only when the raw target stays below the
	// current target by more than this fraction (N3).
	HysteresisBand float64
	// ShrinkHold: how long the raw target must stay below the band before
	// any shrink happens — the thrash_lull defense.
	ShrinkHold time.Duration
	// MaxShrinkFraction bounds one decision's downward step.
	MaxShrinkFraction float64
	// LeadTimePrior seeds the acquisition-latency estimate before the
	// funnel has observations.
	LeadTimePrior time.Duration
	// SurgeFloorHosts keeps a minimum warm float for the pool (surge lanes
	// for large tiers, feature 5).
	SurgeFloorHosts int
}

// DefaultTuning is the balanced posture.
func DefaultTuning() Tuning {
	return Tuning{
		Fractile:          0.80,
		HysteresisBand:    0.10,
		ShrinkHold:        10 * time.Minute,
		MaxShrinkFraction: 0.20,
		LeadTimePrior:     90 * time.Second,
		SurgeFloorHosts:   0,
	}
}

// Demand is the forecast demand distribution over the pool's lead time, in
// step-slots (ledger.ForecastWindow output mapped to the pool).
type Demand struct {
	Mean float64
	Std  float64
	// PendingNow is the reactive error term: steps waiting right now that
	// the forecast failed to position for (F1).
	PendingNow int
}

type poolState struct {
	lead       ewmaDuration
	lastTarget int
	belowSince time.Time
	haveBelow  bool
}

// Manager computes warm host targets per pool. Not safe for concurrent use;
// owned by the control loop (I6).
type Manager struct {
	clk    clock.Clock
	tuning map[core.PoolKey]Tuning
	state  map[core.PoolKey]*poolState
}

// New returns a Manager on clk.
func New(clk clock.Clock) *Manager {
	return &Manager{clk: clk, tuning: make(map[core.PoolKey]Tuning), state: make(map[core.PoolKey]*poolState)}
}

// Configure sets the derived tuning for a pool.
func (m *Manager) Configure(k core.PoolKey, t Tuning) { m.tuning[k] = t }

func (m *Manager) pool(k core.PoolKey) (*poolState, Tuning) {
	s, ok := m.state[k]
	if !ok {
		s = &poolState{}
		m.state[k] = s
	}
	t, ok := m.tuning[k]
	if !ok {
		t = DefaultTuning()
	}
	if s.lead.value == 0 {
		s.lead.value = float64(t.LeadTimePrior)
	}
	return s, t
}

// ObserveLeadTime feeds an observed acquisition-funnel latency (order placed
// → host claimable) into the pool's lead-time estimate.
func (m *Manager) ObserveLeadTime(k core.PoolKey, d time.Duration) {
	s, _ := m.pool(k)
	s.lead.update(float64(d))
}

// LeadTime returns the pool's current lead-time estimate — the newsvendor
// window and the horizon the forecaster is queried over.
func (m *Manager) LeadTime(k core.PoolKey) time.Duration {
	s, _ := m.pool(k)
	return time.Duration(s.lead.value)
}

// Target converts the demand distribution into a warm host target for the
// pool. slotsPerHost is the pool shape's sandbox capacity per host.
//
// Newsvendor core (F3): stock Q* = μ + z(q)·σ slots over the lead time.
// Reactive correction (F1): pending steps add directly — they are forecast
// error made visible. Asymmetry (N3): the result is applied instantly when
// rising; falling targets must clear the hysteresis band for ShrinkHold and
// then step down at most MaxShrinkFraction per decision.
func (m *Manager) Target(k core.PoolKey, d Demand, slotsPerHost int) int {
	s, tun := m.pool(k)
	if slotsPerHost < 1 {
		slotsPerHost = 1
	}
	slots := d.Mean + zScore(tun.Fractile)*d.Std + float64(d.PendingNow)
	if slots < 0 {
		slots = 0
	}
	raw := int(math.Ceil(slots / float64(slotsPerHost)))
	if raw < tun.SurgeFloorHosts {
		raw = tun.SurgeFloorHosts
	}

	now := m.clk.Now()
	switch {
	case raw >= s.lastTarget:
		// Fast up: forecast or error says grow — grow now.
		s.lastTarget = raw
		s.haveBelow = false
	case float64(raw) >= float64(s.lastTarget)*(1-tun.HysteresisBand):
		// Inside the band: hold position (thrash_lull defense).
		s.haveBelow = false
	default:
		// Below the band: shrink only after ShrinkHold, and gently.
		if !s.haveBelow {
			s.haveBelow = true
			s.belowSince = now
			break
		}
		if now.Sub(s.belowSince) < tun.ShrinkHold {
			break
		}
		maxStep := int(math.Ceil(float64(s.lastTarget) * tun.MaxShrinkFraction))
		if maxStep < 1 {
			maxStep = 1
		}
		next := s.lastTarget - maxStep
		if next < raw {
			next = raw
		}
		s.lastTarget = next
		// Re-arm the hold so the next step down also waits.
		s.belowSince = now
	}
	return s.lastTarget
}

// Disposition is the fate of a surplus drained host (Appendix A:
// soft_delete_grace_period becomes a forecast-conditional hold).
type Disposition string

// Dispositions, ordered from warmest to gone.
const (
	// HoldWarm: the next wave will need it — keep it claimable.
	HoldWarm Disposition = "hold-warm"
	// StopResume: park it in the stopped tier (feature 4: stopped-host
	// resume is the mid-latency rung of the claim ladder).
	StopResume Disposition = "stop-resume"
	// Terminate: no forecast justifies the spend.
	Terminate Disposition = "terminate"
)

// Dispose decides what happens to one surplus host given the demand
// forecast over the hold horizon (nextWaveSlots) versus current warm slots.
// Not a timer: a forecast decision (Appendix A.2, soft_delete obituary).
func (m *Manager) Dispose(k core.PoolKey, nextWaveSlots float64, warmSlotsAfterDrop int) Disposition {
	if float64(warmSlotsAfterDrop) < nextWaveSlots {
		return HoldWarm
	}
	// Stopped hosts cover the second-degree uncertainty band: keep the
	// host resumable while the forecast says the wave could still come.
	if float64(warmSlotsAfterDrop) < nextWaveSlots*2 {
		return StopResume
	}
	return Terminate
}

// zScore is the standard normal quantile via the error function inverse:
// z(q) = √2 · erfinv(2q−1).
func zScore(q float64) float64 {
	if q <= 0 {
		return -4
	}
	if q >= 1 {
		return 4
	}
	return math.Sqrt2 * math.Erfinv(2*q-1)
}

type ewmaDuration struct {
	value float64
}

const leadAlpha = 0.2

func (e *ewmaDuration) update(x float64) {
	if e.value == 0 {
		e.value = x
		return
	}
	e.value = leadAlpha*x + (1-leadAlpha)*e.value
}
