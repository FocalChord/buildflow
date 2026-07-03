// Package simcell is the Wind Tunnel's environment plane (feature 13,
// SimCell): thousands of simulated hosts and sandboxes with no kernels
// involved, kwok-style. It keeps executing running steps even when the
// brain dies — which is exactly what brain_kill_midwave asserts (N2, I5).
package simcell

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/sim/engine"
)

// KillCause labels why a sandbox died before finishing.
type KillCause string

// Kill causes. Only KillPreempt is a Buildflow action (I1 scope).
const (
	KillPreempt KillCause = "preempt"
	KillReclaim KillCause = "reclaim"
	KillLost    KillCause = "lost"
)

// KillRecord is one prematurely dead sandbox.
type KillRecord struct {
	Step  core.Step
	Cause KillCause
}

type sandbox struct {
	step    core.Step
	started time.Time
	gen     int
	dead    bool
}

type simHost struct {
	id      core.HostID
	pool    core.PoolKey
	tainted bool
	boxes   map[core.StepID]*sandbox
}

// Cell implements controller.CellPort on the discrete-event engine.
type Cell struct {
	eng *engine.Engine
	id  core.CellID
	// JoinP50/JoinSigma parameterize host join latency (running → claimable).
	JoinP50   time.Duration
	JoinSigma float64
	// DurOf returns a step's true duration (SimWorkload owns the truth;
	// the oracle only predicts it).
	DurOf func(core.Step) time.Duration
	// PassOf returns a step's true outcome.
	PassOf func(core.Step) bool

	hosts  map[core.HostID]*simHost
	queue  []controller.CellEvent
	killed []KillRecord
	// violations counts destructive calls without a valid receipt (I1).
	violations int
	gen        int
}

// New returns a Cell on the engine.
func New(eng *engine.Engine, id core.CellID) *Cell {
	return &Cell{
		eng:     eng,
		id:      id,
		JoinP50: 20 * time.Second, JoinSigma: 0.3,
		hosts: make(map[core.HostID]*simHost),
	}
}

// HostArrives schedules a provider-running host's join into the cell.
func (c *Cell) HostArrives(pool core.PoolKey, host core.HostID) {
	join := time.Duration(c.eng.Rand("cell-join").LogNormal(math.Log(float64(c.JoinP50)), c.JoinSigma))
	if join < time.Second {
		join = time.Second
	}
	c.eng.ScheduleAfter(join, "join", func() {
		if _, ok := c.hosts[host]; ok {
			return
		}
		c.hosts[host] = &simHost{id: host, pool: pool, boxes: make(map[core.StepID]*sandbox)}
		c.queue = append(c.queue, controller.CellEvent{Kind: controller.CellHostJoined, Pool: pool, Host: host})
	})
}

// StartStep implements controller.CellPort: claim a sandbox and run.
func (c *Cell) StartStep(_ context.Context, pool core.PoolKey, host core.HostID, s core.Step) error {
	h, ok := c.hosts[host]
	if !ok {
		return fmt.Errorf("simcell: unknown host %s", host)
	}
	if _, dup := h.boxes[s.ID]; dup {
		return fmt.Errorf("simcell: step %s already on %s", s.ID, host)
	}
	c.gen++
	box := &sandbox{step: s, started: c.eng.Now(), gen: c.gen}
	h.boxes[s.ID] = box

	dur := 10 * time.Minute
	if c.DurOf != nil {
		dur = c.DurOf(s)
	}
	if s.Timeout > 0 && dur > s.Timeout {
		dur = s.Timeout // the step timeout bounds residual work (§A.3)
	}
	pass := true
	if c.PassOf != nil {
		pass = c.PassOf(s)
	}
	c.eng.ScheduleAfter(dur, "finish", func() {
		cur, ok := h.boxes[s.ID]
		if !ok || cur.gen != box.gen || cur.dead {
			return // killed or replaced meanwhile
		}
		delete(h.boxes, s.ID)
		c.queue = append(c.queue, controller.CellEvent{
			Kind: controller.CellStepFinished, Pool: pool, Host: host, Step: s.ID, Passed: pass,
		})
	})
	return nil
}

// Taint implements controller.CellPort.
func (c *Cell) Taint(_ context.Context, _ core.PoolKey, host core.HostID, on bool) error {
	if h, ok := c.hosts[host]; ok {
		h.tainted = on
	}
	return nil
}

// Preempt implements controller.CellPort: the sandbox-kill boundary spends
// the receipt (N2); anything less is counted as a violation and refused.
func (c *Cell) Preempt(_ context.Context, _ core.PoolKey, host core.HostID, stepID core.StepID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.PreemptStep, host); err != nil {
		c.violations++
		return fmt.Errorf("simcell: preempt %s on %s: %w", stepID, host, err)
	}
	h, ok := c.hosts[host]
	if !ok {
		return fmt.Errorf("simcell: unknown host %s", host)
	}
	box, ok := h.boxes[stepID]
	if !ok {
		return fmt.Errorf("simcell: step %s not on %s", stepID, host)
	}
	box.dead = true
	delete(h.boxes, stepID)
	c.killed = append(c.killed, KillRecord{Step: box.step, Cause: KillPreempt})
	return nil
}

// Events implements controller.CellPort.
func (c *Cell) Events(context.Context) ([]controller.CellEvent, error) {
	out := c.queue
	c.queue = nil
	return out, nil
}

// HostDies removes a host violently (reclaim, hardware loss): running
// sandboxes die with it and the loss is announced.
func (c *Cell) HostDies(host core.HostID, cause string) {
	h, ok := c.hosts[host]
	if !ok {
		return
	}
	ids := make([]core.StepID, 0, len(h.boxes))
	for id := range h.boxes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	kc := KillReclaim
	if cause != "reclaim" {
		kc = KillLost
	}
	for _, id := range ids {
		box := h.boxes[id]
		box.dead = true
		c.killed = append(c.killed, KillRecord{Step: box.step, Cause: kc})
	}
	delete(c.hosts, host)
	c.queue = append(c.queue, controller.CellEvent{Kind: controller.CellHostLeft, Pool: h.pool, Host: host})
}

// HostQuietRemove removes an empty host without an event (buildflow
// stop/terminate: the brain already knows). Removing a non-empty host this
// way would be a guard failure; it is refused and counted (I1 sensor).
func (c *Cell) HostQuietRemove(host core.HostID) {
	h, ok := c.hosts[host]
	if !ok {
		return
	}
	if len(h.boxes) > 0 {
		c.violations++
		return
	}
	delete(c.hosts, host)
}

// Killed returns every prematurely dead sandbox (I1 assertions).
func (c *Cell) Killed() []KillRecord {
	out := make([]KillRecord, len(c.killed))
	copy(out, c.killed)
	return out
}

// Violations counts destructive calls refused for missing receipts plus
// quiet removals of occupied hosts (must be 0, I1).
func (c *Cell) Violations() int { return c.violations }

// RunningSteps counts live sandboxes across the cell.
func (c *Cell) RunningSteps() int {
	n := 0
	for _, h := range c.hosts {
		n += len(h.boxes)
	}
	return n
}

// SnapshotCell enumerates the cell's world for brain recovery (I5).
func (c *Cell) SnapshotCell() []controller.CellHostSnapshot {
	ids := make([]core.HostID, 0, len(c.hosts))
	for id := range c.hosts {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]controller.CellHostSnapshot, 0, len(ids))
	for _, id := range ids {
		h := c.hosts[id]
		snap := controller.CellHostSnapshot{Pool: h.pool, Host: h.id, Tainted: h.tainted}
		stepIDs := make([]core.StepID, 0, len(h.boxes))
		for sid := range h.boxes {
			stepIDs = append(stepIDs, sid)
		}
		sort.Slice(stepIDs, func(i, j int) bool { return stepIDs[i] < stepIDs[j] })
		for _, sid := range stepIDs {
			snap.Steps = append(snap.Steps, h.boxes[sid].step)
		}
		out = append(out, snap)
	}
	return out
}
