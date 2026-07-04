// Package placer implements the Cohort Placer (feature 5, F4): shape-
// segregated pools, drain-deadline bin-packing by predicted finish time,
// residual-work drain selection, cache-affinity scoring (F7), and deadline
// shifting for scheduled work (feature 9). Placement and scaling are one
// decision: machines empty as cohorts instead of bleeding stragglers.
//
// The placer is also the guard's PlacementView: a step assigned here counts
// as on its host from the moment of assignment, closing the in-flight
// window N2 cares about.
package placer

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/oracle"
)

// ErrLaneViolation is returned when an effectively-PROTECTED step is offered
// to a spot-lane pool. The controller routes contracts to lanes; this is the
// structural backstop (feature 7: "PROTECTED steps structurally excluded").
var ErrLaneViolation = errors.New("placer: PROTECTED step may not enter a spot lane")

// DeadlineSafety is the margin the deadline shifter keeps between a
// scheduled step's predicted finish and its completion window (feature 9).
const DeadlineSafety = 10 * time.Minute

// cohortBucket quantizes predicted finish times so machines accumulate
// steps that finish together (F4).
const cohortBucket = 30 * time.Minute

// affinityWindow is how long a repo's caches on a host are considered hot (F7).
const affinityWindow = 30 * time.Minute

// Assignment is one placement decision to actuate.
type Assignment struct {
	Step core.Step
	Host core.HostID
}

type placed struct {
	step      core.Step
	startedAt time.Time
}

type hostInfo struct {
	id       core.HostID
	slots    int
	draining bool
	deadline time.Time // cohort drain deadline, set at first placement
	steps    map[core.StepID]*placed
	repos    map[string]time.Time // repo → last run, for cache affinity
	added    time.Time
}

func (h *hostInfo) free() int { return h.slots - len(h.steps) }

type pending struct {
	step       core.Step
	enqueuedAt time.Time
	eligibleAt time.Time // deadline shifter: earliest non-surplus start
}

type poolPlacer struct {
	hosts map[core.HostID]*hostInfo
	queue []*pending
}

// GateKeeper is the QoS admission interface the placer consults during
// contention (feature 10). Implementations meter per-tenant burst draw.
type GateKeeper interface {
	// Admit reports whether the tenant may claim a warm slot now and, if
	// so, consumes one credit.
	Admit(tenant core.TenantID) bool
}

// admitAll is used when no QoS gate is configured.
type admitAll struct{}

// Admit implements GateKeeper by always admitting.
func (admitAll) Admit(core.TenantID) bool { return true }

// Placer owns placement state for every pool. Not safe for concurrent use;
// the control loop owns it (I6).
type Placer struct {
	clk    clock.Clock
	pred   oracle.Predictor
	gate   GateKeeper
	caps   func(core.Contract) core.Contract // contracts.Capabilities.Effective
	pools  map[core.PoolKey]*poolPlacer
	byHost map[core.HostID]core.PoolKey
}

// New wires the placer to its clock, duration predictor, QoS gate (nil for
// none) and the effective-contract function from contracts.Capabilities.
func New(clk clock.Clock, pred oracle.Predictor, gate GateKeeper, effective func(core.Contract) core.Contract) *Placer {
	if gate == nil {
		gate = admitAll{}
	}
	if effective == nil {
		effective = func(c core.Contract) core.Contract { return c }
	}
	return &Placer{
		clk:    clk,
		pred:   pred,
		gate:   gate,
		caps:   effective,
		pools:  make(map[core.PoolKey]*poolPlacer),
		byHost: make(map[core.HostID]core.PoolKey),
	}
}

func (p *Placer) pool(k core.PoolKey) *poolPlacer {
	pp, ok := p.pools[k]
	if !ok {
		pp = &poolPlacer{hosts: make(map[core.HostID]*hostInfo)}
		p.pools[k] = pp
	}
	return pp
}

// AddHost registers a claimable host with its sandbox slot count.
func (p *Placer) AddHost(k core.PoolKey, id core.HostID, slots int) {
	pp := p.pool(k)
	if _, ok := pp.hosts[id]; ok {
		return
	}
	pp.hosts[id] = &hostInfo{
		id: id, slots: slots,
		steps: make(map[core.StepID]*placed),
		repos: make(map[string]time.Time),
		added: p.clk.Now(),
	}
	p.byHost[id] = k
}

// RemoveHost forgets a host (terminated or reclaimed) and returns the steps
// that were running on it so the controller can requeue per contract.
func (p *Placer) RemoveHost(k core.PoolKey, id core.HostID) []core.Step {
	pp := p.pool(k)
	h, ok := pp.hosts[id]
	if !ok {
		return nil
	}
	delete(pp.hosts, id)
	delete(p.byHost, id)
	out := make([]core.Step, 0, len(h.steps))
	for _, pl := range h.steps {
		out = append(out, pl.step)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Enqueue adds a step to its pool's pending queue. Scheduled steps with a
// completion window are deadline-shifted: their eligible start is
// deadline − predicted P90 − safety, and before that instant they claim
// only surplus capacity (feature 9).
func (p *Placer) Enqueue(k core.PoolKey, s core.Step) error {
	if k.Lane == core.LaneSpot && p.caps(s.Contract) == core.PROTECTED {
		return fmt.Errorf("%w: step %s pool %s", ErrLaneViolation, s.ID, k)
	}
	now := p.clk.Now()
	pd := pending{step: s, enqueuedAt: now, eligibleAt: now}
	if s.Class == core.ClassScheduled && !s.Deadline.IsZero() {
		est := p.pred.Predict(s.OracleKey(), s.Tier)
		el := s.Deadline.Add(-est.P90).Add(-DeadlineSafety)
		if el.After(now) {
			pd.eligibleAt = el
		}
	}
	pp := p.pool(k)
	pp.queue = append(pp.queue, &pd)
	return nil
}

// queueLess orders the pending queue: interactive before scheduled, then
// earlier enqueue first (interactive) or tighter eligibility first
// (scheduled). Deterministic tie-break by step ID (I6).
func queueLess(a, b *pending) bool {
	ai, bi := a.step.Class == core.ClassInteractive, b.step.Class == core.ClassInteractive
	if ai != bi {
		return ai
	}
	if !a.enqueuedAt.Equal(b.enqueuedAt) {
		return a.enqueuedAt.Before(b.enqueuedAt)
	}
	return a.step.ID < b.step.ID
}

// Assign matches pending steps to free warm slots and returns the
// assignments, applying QoS admission during contention (feature 10) and
// the deadline shifter's eligibility rule. Steps are marked on their hosts
// immediately (PlacementView truth).
func (p *Placer) Assign(k core.PoolKey) []Assignment {
	pp := p.pool(k)
	now := p.clk.Now()
	sort.SliceStable(pp.queue, func(i, j int) bool { return queueLess(pp.queue[i], pp.queue[j]) })

	freeSlots := 0
	for _, h := range pp.hosts {
		if !h.draining {
			freeSlots += h.free()
		}
	}

	var out []Assignment
	var stay []*pending
	interactivePending := 0
	for _, pd := range pp.queue {
		if pd.step.Class == core.ClassInteractive {
			interactivePending++
		}
	}
	for _, pd := range pp.queue {
		if freeSlots == 0 {
			stay = append(stay, pd)
			continue
		}
		// Deadline shifter: not yet eligible → only surplus capacity, and
		// only when no interactive work waits (feature 9: cron load
		// subsidizes interactive, never competes with it).
		if pd.eligibleAt.After(now) && (interactivePending > 0 || freeSlots <= len(stay)) {
			stay = append(stay, pd)
			continue
		}
		// QoS: contention is when the queue exceeds free slots (N7).
		contention := len(pp.queue) > freeSlots
		if contention && !p.gate.Admit(pd.step.Tenant) {
			stay = append(stay, pd)
			continue
		}
		host := p.chooseHost(pp, pd.step, now)
		if host == nil {
			stay = append(stay, pd)
			continue
		}
		host.steps[pd.step.ID] = &placed{step: pd.step, startedAt: now}
		host.repos[pd.step.Repo] = now
		if host.deadline.IsZero() {
			est := p.pred.Predict(pd.step.OracleKey(), pd.step.Tier)
			host.deadline = now.Add(est.P50).Truncate(cohortBucket).Add(cohortBucket)
		}
		freeSlots--
		if pd.step.Class == core.ClassInteractive {
			interactivePending--
		}
		out = append(out, Assignment{Step: pd.step, Host: host.id})
	}
	pp.queue = stay
	return out
}

// chooseHost scores candidate hosts for a step: cache affinity first (F7),
// then cohort fit — the host whose drain deadline is nearest the step's
// predicted finish (F4) — then packing density. Deterministic tie-break by
// host ID (I6).
func (p *Placer) chooseHost(pp *poolPlacer, s core.Step, now time.Time) *hostInfo {
	est := p.pred.Predict(s.OracleKey(), s.Tier)
	finish := now.Add(est.P50)

	ids := make([]core.HostID, 0, len(pp.hosts))
	for id := range pp.hosts {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	var best *hostInfo
	var bestScore float64
	for _, id := range ids {
		h := pp.hosts[id]
		if h.draining || h.free() == 0 {
			continue
		}
		score := 0.0
		if last, ok := h.repos[s.Repo]; ok && now.Sub(last) <= affinityWindow {
			score += 1000 // hot caches dominate (P6: order-of-magnitude effect)
		}
		if !h.deadline.IsZero() {
			delta := h.deadline.Sub(finish)
			if delta < 0 {
				delta = -delta
			}
			score -= delta.Minutes() // cohort fit
		} else {
			// Opening a fresh host costs a full cohort bucket: steps that
			// finish together pack together, and empty hosts stay empty
			// until the cohort distance justifies opening them (F4 — this
			// is what makes machines drain as cohorts, not stragglers).
			score -= cohortBucket.Minutes()
		}
		score += float64(len(h.steps)) * 0.1 // pack fuller hosts first
		if best == nil || score > bestScore {
			best, bestScore = h, score
		}
	}
	return best
}

// StepFinished removes a completed step from its host and returns it with
// its start time for oracle training and SLO accounting.
func (p *Placer) StepFinished(host core.HostID, id core.StepID) (core.Step, time.Time, bool) {
	k, ok := p.byHost[host]
	if !ok {
		return core.Step{}, time.Time{}, false
	}
	h := p.pool(k).hosts[host]
	pl, ok := h.steps[id]
	if !ok {
		return core.Step{}, time.Time{}, false
	}
	delete(h.steps, id)
	return pl.step, pl.startedAt, true
}

// SetDraining marks or unmarks a host as draining: no new claims (the
// taint-and-wait Escalator got right, kept verbatim for every contract).
func (p *Placer) SetDraining(k core.PoolKey, id core.HostID, draining bool) {
	if h, ok := p.pool(k).hosts[id]; ok {
		h.draining = draining
	}
}

// SelectDrain returns up to n non-draining hosts with the least predicted
// residual work (F4: drain by residual work, never age) — never a host that
// just accepted a two-hour step.
func (p *Placer) SelectDrain(k core.PoolKey, n int) []core.HostID {
	pp := p.pool(k)
	now := p.clk.Now()
	type cand struct {
		id       core.HostID
		residual time.Duration
	}
	var cands []cand
	for id, h := range pp.hosts {
		if h.draining {
			continue
		}
		var res time.Duration
		for _, pl := range h.steps {
			res += p.pred.PredictRemaining(pl.step.OracleKey(), pl.step.Tier, now.Sub(pl.startedAt))
		}
		cands = append(cands, cand{id: id, residual: res})
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].residual != cands[j].residual {
			return cands[i].residual < cands[j].residual
		}
		return cands[i].id < cands[j].id
	})
	if n > len(cands) {
		n = len(cands)
	}
	out := make([]core.HostID, 0, n)
	for _, c := range cands[:n] {
		out = append(out, c.id)
	}
	return out
}

// SelectRotation returns non-draining hosts older than maxAge, oldest first —
// the max-host-age constraint priced as a rotation cohort, never a
// synchronized purge (F7, cache_torch): the controller rotates them through
// the token bucket like any other actuation.
func (p *Placer) SelectRotation(k core.PoolKey, maxAge time.Duration) []core.HostID {
	pp := p.pool(k)
	now := p.clk.Now()
	type cand struct {
		id    core.HostID
		added time.Time
	}
	var cands []cand
	for id, h := range pp.hosts {
		if !h.draining && now.Sub(h.added) > maxAge {
			cands = append(cands, cand{id, h.added})
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		if !cands[i].added.Equal(cands[j].added) {
			return cands[i].added.Before(cands[j].added)
		}
		return cands[i].id < cands[j].id
	})
	out := make([]core.HostID, 0, len(cands))
	for _, c := range cands {
		out = append(out, c.id)
	}
	return out
}

// DrainedEmpty returns draining hosts that have emptied — the only hosts
// the controller may ask the guard to terminate (N2).
func (p *Placer) DrainedEmpty(k core.PoolKey) []core.HostID {
	pp := p.pool(k)
	var out []core.HostID
	for id, h := range pp.hosts {
		if h.draining && len(h.steps) == 0 {
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Pending returns the pool's queue depth.
func (p *Placer) Pending(k core.PoolKey) int { return len(p.pool(k).queue) }

// OldestWait returns how long the eligible head of the queue has waited —
// the reactive loop's SLO error signal (N1).
func (p *Placer) OldestWait(k core.PoolKey) time.Duration {
	now := p.clk.Now()
	var oldest time.Duration
	for _, pd := range p.pool(k).queue {
		if pd.eligibleAt.After(now) {
			continue // deadline-shifted work is not late, it is parked
		}
		if w := now.Sub(pd.enqueuedAt); w > oldest {
			oldest = w
		}
	}
	return oldest
}

// EligiblePending counts queued steps that are eligible to start now — the
// reactive error term for inventory sizing (F1).
func (p *Placer) EligiblePending(k core.PoolKey) int {
	now := p.clk.Now()
	n := 0
	for _, pd := range p.pool(k).queue {
		if !pd.eligibleAt.After(now) {
			n++
		}
	}
	return n
}

// Hosts returns the pool's host IDs in deterministic order.
func (p *Placer) Hosts(k core.PoolKey) []core.HostID {
	pp := p.pool(k)
	out := make([]core.HostID, 0, len(pp.hosts))
	for id := range pp.hosts {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// HostLoad returns (used, slots) for a host.
func (p *Placer) HostLoad(k core.PoolKey, id core.HostID) (used, slots int) {
	if h, ok := p.pool(k).hosts[id]; ok {
		return len(h.steps), h.slots
	}
	return 0, 0
}

// StepsOn implements contracts.PlacementView: every step placed on or in
// flight to the host (assignment marks immediately, so in-flight counts).
func (p *Placer) StepsOn(host core.HostID) []core.Step {
	k, ok := p.byHost[host]
	if !ok {
		return nil
	}
	h := p.pool(k).hosts[host]
	out := make([]core.Step, 0, len(h.steps))
	for _, pl := range h.steps {
		out = append(out, pl.step)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// HostExists implements contracts.PlacementView.
func (p *Placer) HostExists(host core.HostID) bool {
	_, ok := p.byHost[host]
	return ok
}

// Draining reports whether a host is currently marked draining.
func (p *Placer) Draining(k core.PoolKey, id core.HostID) bool {
	if h, ok := p.pool(k).hosts[id]; ok {
		return h.draining
	}
	return false
}

// RestorePlaced re-registers steps already running on a host — brain
// recovery reconciling from the world after a restart (I5). It never
// starts anything; it only makes the PlacementView tell the truth again.
func (p *Placer) RestorePlaced(k core.PoolKey, host core.HostID, steps []core.Step, startedAt time.Time) {
	h, ok := p.pool(k).hosts[host]
	if !ok {
		return
	}
	for _, s := range steps {
		if _, exists := h.steps[s.ID]; !exists {
			h.steps[s.ID] = &placed{step: s, startedAt: startedAt}
		}
	}
}

// Withdraw removes a still-queued step (never started) from the pool's
// pending queue, returning whether it was found. Shadow mode needs this:
// a real pod can finish before the shadow placer assigned its step, and a
// step the world already completed must stop counting as pending demand.
func (p *Placer) Withdraw(k core.PoolKey, id core.StepID) bool {
	pp := p.pool(k)
	for i, pd := range pp.queue {
		if pd.step.ID == id {
			pp.queue = append(pp.queue[:i], pp.queue[i+1:]...)
			return true
		}
	}
	return false
}
