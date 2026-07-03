// Package controller is Buildflow's brain: the two-loop control system
// (N3) that turns the demand ledger's forecast and the reactive error term
// into order-book actuation, placement, drains, and dispositions — all on
// virtual or real time behind ports (N9: every effect is swappable).
package controller

import (
	"context"

	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
)

// CloudEventKind labels Tier-1 capacity-plane events.
type CloudEventKind string

// Cloud event kinds.
const (
	// CloudFill: the provider delivered one host against an order.
	CloudFill CloudEventKind = "fill"
	// CloudOrderFailed: the provider refused an order (ICE, quota, throttle).
	CloudOrderFailed CloudEventKind = "order-failed"
	// CloudSpotReclaim: the provider is taking a spot host back.
	CloudSpotReclaim CloudEventKind = "spot-reclaim"
	// CloudHostLost: a host vanished (phantom boot, hardware death).
	CloudHostLost CloudEventKind = "host-lost"
	// CloudHostStopped: a stop request completed; host is resumable.
	CloudHostStopped CloudEventKind = "host-stopped"
)

// CloudEvent is one capacity-plane occurrence.
type CloudEvent struct {
	Kind   CloudEventKind
	Pool   core.PoolKey
	Order  core.OrderID
	Host   core.HostID
	Reason string
}

// CloudPort is the Tier-1 host acquirer the brain actuates (feature 3).
// Implementations: SimCloud (Wind Tunnel) and the AWS provider. Destructive
// methods require a guard receipt and must contracts.Spend it immediately
// before acting (N2).
type CloudPort interface {
	// PlaceOrder submits a capacity ask; fills/failures arrive as events.
	PlaceOrder(ctx context.Context, o orderbook.Order) error
	// CancelOrder withdraws whatever remains of an order at the provider.
	CancelOrder(ctx context.Context, pool core.PoolKey, id core.OrderID) error
	// Terminate destroys an empty host (guard receipt required).
	Terminate(ctx context.Context, pool core.PoolKey, host core.HostID, r *contracts.Receipt) error
	// Stop parks an empty host for warm resume (guard receipt required —
	// same empty-host rule as Terminate).
	Stop(ctx context.Context, pool core.PoolKey, host core.HostID, r *contracts.Receipt) error
	// Start resumes a stopped host; it rejoins through the normal funnel.
	Start(ctx context.Context, pool core.PoolKey, host core.HostID) error
	// Events drains capacity-plane events since the last call.
	Events(ctx context.Context) ([]CloudEvent, error)
}

// CellEventKind labels cell-plane (Tier-2) events.
type CellEventKind string

// Cell event kinds.
const (
	// CellHostJoined: a host joined the cell and is claimable (warm).
	CellHostJoined CellEventKind = "host-joined"
	// CellStepFinished: a sandboxed step ran to completion.
	CellStepFinished CellEventKind = "step-finished"
	// CellHostLeft: the cell lost a host (node gone).
	CellHostLeft CellEventKind = "host-left"
)

// CellEvent is one cell-plane occurrence.
type CellEvent struct {
	Kind   CellEventKind
	Pool   core.PoolKey
	Host   core.HostID
	Step   core.StepID
	Passed bool
}

// CellPort is one cell's sandbox fabric (feature 3 Tier-2): it starts steps
// on hosts, taints hosts, and reports lifecycle events. Implementations:
// SimCell (Wind Tunnel) and the kwok/Kubernetes cell agent.
type CellPort interface {
	// StartStep claims a sandbox on host and launches the step.
	StartStep(ctx context.Context, pool core.PoolKey, host core.HostID, s core.Step) error
	// Taint marks a host unschedulable (true) or schedulable (false).
	Taint(ctx context.Context, pool core.PoolKey, host core.HostID, on bool) error
	// Preempt kills one sandbox (guard receipt required; contracts.Spend
	// at the boundary).
	Preempt(ctx context.Context, pool core.PoolKey, host core.HostID, step core.StepID, r *contracts.Receipt) error
	// Events drains cell-plane events since the last call.
	Events(ctx context.Context) ([]CellEvent, error)
}

// HostRecord is one provider-side host in a recovery snapshot (I5).
type HostRecord struct {
	Pool  core.PoolKey
	Host  core.HostID
	State core.HostState
}

// CellHostSnapshot is one cell host and its running steps in a recovery
// snapshot (I5).
type CellHostSnapshot struct {
	Pool    core.PoolKey
	Host    core.HostID
	Tainted bool
	Steps   []core.Step
}

// CloudSnapshotter is implemented by cloud ports that can enumerate live
// provider state for brain recovery.
type CloudSnapshotter interface {
	// SnapshotHosts lists non-terminated hosts, deterministically ordered.
	SnapshotHosts() []HostRecord
}

// CellSnapshotter is implemented by cell ports that can enumerate cell
// state for brain recovery.
type CellSnapshotter interface {
	// SnapshotCell lists joined hosts with their running steps.
	SnapshotCell() []CellHostSnapshot
}
