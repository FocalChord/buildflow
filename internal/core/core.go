// Package core holds Buildflow's shared domain vocabulary, mirroring
// design-doc.md: steps and their interruptibility contracts (§4.4), memory
// tiers, QoS classes (feature 10), shape-segregated pool keys (F4), and the
// three-dimensional resource model (F6). It depends on nothing but the
// standard library so every other package can speak it.
package core

import (
	"fmt"
	"time"
)

// StepID uniquely identifies a build step across the platform.
type StepID string

// TenantID identifies the customer workspace a step belongs to (N7 fairness).
type TenantID string

// HostID identifies a Tier-1 machine (F2).
type HostID string

// SandboxID identifies a single-use isolated sandbox on a host (F2, N6).
type SandboxID string

// CellID identifies one cell of the federation (F8).
type CellID string

// OrderID identifies a capacity order in the order book (I2).
type OrderID string

// Tier is the memory-tier multiplier of a step: 1x, 2x, 4x or 8x.
type Tier int

// The four step size tiers of the platform (design §0).
const (
	Tier1x Tier = 1
	Tier2x Tier = 2
	Tier4x Tier = 4
	Tier8x Tier = 8
)

// Valid reports whether t is one of the defined tiers.
func (t Tier) Valid() bool { return t == 1 || t == 2 || t == 4 || t == 8 }

// String renders the conventional "4x" form.
func (t Tier) String() string { return fmt.Sprintf("%dx", int(t)) }

// Arch is a CPU architecture pools segregate on (F4).
type Arch string

// Architectures supported in v1.
const (
	ArchAMD64 Arch = "amd64"
	ArchARM64 Arch = "arm64"
)

// QoSClass separates human-blocking from schedulable work (feature 10, N7).
type QoSClass string

// QoS classes. Interactive work preempts scheduled work for warm inventory.
const (
	ClassInteractive QoSClass = "interactive" // a developer is watching (P2)
	ClassScheduled   QoSClass = "scheduled"   // crons and deadline-shifted work
)

// Contract is a step's interruptibility contract (§4.4, F5). The zero value
// is deliberately PROTECTED: an unclassified step gets the strongest
// guarantee, never the cheapest.
type Contract uint8

// The three contract levels. Spot eligibility, migration, defragmentation
// and preemption key off this bit and only this bit (F5).
const (
	// PROTECTED steps (deploys, side-effectful) are never preempted, never
	// on spot, never migrated (N2).
	PROTECTED Contract = iota
	// RESTARTABLE steps are idempotent; they may be killed-and-requeued
	// under a strict budgeted policy and may run on spot capacity.
	RESTARTABLE
	// CHECKPOINTABLE steps can be snapshotted and resumed elsewhere. In v1
	// the snapshot engine is absent, so CHECKPOINTABLE degrades to
	// RESTARTABLE exactly as design §4.4 permits (see docs/roadmap.md).
	CHECKPOINTABLE
)

// String implements fmt.Stringer.
func (c Contract) String() string {
	switch c {
	case PROTECTED:
		return "PROTECTED"
	case RESTARTABLE:
		return "RESTARTABLE"
	case CHECKPOINTABLE:
		return "CHECKPOINTABLE"
	default:
		return fmt.Sprintf("Contract(%d)", uint8(c))
	}
}

// Lane is the purchase-option lane of a pool. PROTECTED steps are
// structurally excluded from spot lanes (feature 7).
type Lane string

// Purchase lanes.
const (
	LaneOnDemand Lane = "ondemand"
	LaneSpot     Lane = "spot"
)

// PoolKey names a shape-segregated capacity pool (F4): fragmentation
// starvation is killed structurally by giving each (cell × tier × arch ×
// lane) its own pool and its own inventory position.
type PoolKey struct {
	Cell CellID `json:"cell"`
	Tier Tier   `json:"tier"`
	Arch Arch   `json:"arch"`
	Lane Lane   `json:"lane"`
}

// String renders a stable, human-readable pool name used in metrics, records
// and logs.
func (k PoolKey) String() string {
	return fmt.Sprintf("%s/%s/%s/%s", k.Cell, k.Tier, k.Arch, k.Lane)
}

// Resources is the at-least-three-dimensional capacity model (F6): CPU,
// memory, and I/O (throughput + IOPS + ephemeral disk).
type Resources struct {
	MilliCPU       int64 `json:"milli_cpu"`
	MemoryMiB      int64 `json:"memory_mib"`
	IOPS           int64 `json:"iops"`
	ThroughputMBps int64 `json:"throughput_mbps"`
	EphemeralGiB   int64 `json:"ephemeral_gib"`
}

// Add returns r + o componentwise.
func (r Resources) Add(o Resources) Resources {
	return Resources{
		MilliCPU:       r.MilliCPU + o.MilliCPU,
		MemoryMiB:      r.MemoryMiB + o.MemoryMiB,
		IOPS:           r.IOPS + o.IOPS,
		ThroughputMBps: r.ThroughputMBps + o.ThroughputMBps,
		EphemeralGiB:   r.EphemeralGiB + o.EphemeralGiB,
	}
}

// Fits reports whether r fits inside capacity c.
func (r Resources) Fits(c Resources) bool {
	return r.MilliCPU <= c.MilliCPU && r.MemoryMiB <= c.MemoryMiB &&
		r.IOPS <= c.IOPS && r.ThroughputMBps <= c.ThroughputMBps &&
		r.EphemeralGiB <= c.EphemeralGiB
}

// Step is the unit of work: a run-to-completion build step (design §0).
type Step struct {
	ID       StepID   `json:"id"`
	Tenant   TenantID `json:"tenant"`
	Repo     string   `json:"repo"`
	Name     string   `json:"name"` // step name within the pipeline
	Tier     Tier     `json:"tier"`
	Arch     Arch     `json:"arch"`
	Class    QoSClass `json:"class"`
	Contract Contract `json:"contract"`

	// EnqueuedAt is when the platform asked for the step to start; the
	// time-to-start SLO clock (N1) starts here.
	EnqueuedAt time.Time `json:"enqueued_at"`
	// Deadline, if set, is a completion window for deadline-shifted
	// scheduled work ("nightly, done by 06:00", feature 9).
	Deadline time.Time `json:"deadline,omitzero"`
	// Timeout bounds the step's run time (2h default, 8h extended).
	Timeout time.Duration `json:"timeout"`
	// Requests is the declared resource reservation for the step's tier.
	Requests Resources `json:"requests"`
}

// OracleKey is the identity durations and outcomes are predicted under
// (P4: the same step in the same repo runs thousands of times).
func (s Step) OracleKey() string { return s.Repo + "#" + s.Name }

// HostState is the Tier-1 machine lifecycle.
type HostState string

// Host lifecycle states. The acquisition funnel (API-accept → boot → join →
// warm → claimable) is tracked per state for funnel SLIs (Appendix A.1).
const (
	HostOrdered     HostState = "ordered"     // accepted by provider, not yet running
	HostBooting     HostState = "booting"     // instance running, agent not joined
	HostJoined      HostState = "joined"      // joined the cell, warming caches
	HostWarm        HostState = "warm"        // claimable warm inventory (F3)
	HostActive      HostState = "active"      // hosting at least one sandbox
	HostDraining    HostState = "draining"    // tainted: no new claims, waiting to empty
	HostStopped     HostState = "stopped"     // stopped-host resume tier (feature 4)
	HostQuarantined HostState = "quarantined" // held for debugging, excluded from targets
	HostTerminated  HostState = "terminated"  // gone; terminal
)

// Host is a Tier-1 machine in the inventory ledger.
type Host struct {
	ID    HostID    `json:"id"`
	Pool  PoolKey   `json:"pool"`
	State HostState `json:"state"`
	// Capacity is what the host offers to sandboxes, F6-dimensional.
	Capacity Resources `json:"capacity"`
	// Warmth scores cache warmth in [0,1]: images, layers, dependency
	// caches (F7). Cold boot is 0; a host that just ran a repo's steps
	// approaches 1 for that repo's pool.
	Warmth float64 `json:"warmth"`
	// LaunchedAt is provider launch time; rotation (max host age) is a
	// constraint priced against re-warm cost, not a selection key (F7).
	LaunchedAt time.Time `json:"launched_at"`
	// DrainDeadline is the cohort drain target the placer packs against (F4).
	DrainDeadline time.Time `json:"drain_deadline,omitzero"`
}
