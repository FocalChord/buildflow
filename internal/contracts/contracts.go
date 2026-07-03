// Package contracts enforces the interruptibility contract system (§4.4, F5)
// and is the single choke point for N2: no Buildflow code path may terminate
// a host or preempt a sandbox without a ticket minted here, and no ticket is
// ever minted for an action that could harm a PROTECTED step.
//
// The guarantee is structural, not conventional: destructive provider and
// cell operations require a *Receipt, receipts come only from Guard.Redeem,
// Redeem accepts only guard-minted single-use tickets, and tickets/receipts
// have unexported fields so no other package can construct a valid one.
package contracts

import (
	"errors"
	"fmt"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// Contract levels re-exported so call sites read exactly like the design doc:
// contracts.PROTECTED, contracts.RESTARTABLE, contracts.CHECKPOINTABLE.
const (
	PROTECTED      = core.PROTECTED
	RESTARTABLE    = core.RESTARTABLE
	CHECKPOINTABLE = core.CHECKPOINTABLE
)

// Action is the kind of destructive operation a ticket authorizes.
type Action string

// The only two destructive actions Buildflow can take. Host termination is
// authorized exclusively for empty hosts: Buildflow never terminates a host
// with any running step; RESTARTABLE work is preempted per sandbox first,
// under budget, and only an empty host may then be terminated (N2).
const (
	// TerminateHost destroys an empty Tier-1 host.
	TerminateHost Action = "terminate-host"
	// PreemptStep kills one sandbox whose step is requeue-safe.
	PreemptStep Action = "preempt-step"
)

// TicketTTL is how long a minted ticket stays redeemable. Long enough for an
// actuation round-trip, short enough that stale intent dies (N2).
const TicketTTL = 2 * time.Minute

// Sentinel errors callers branch on.
var (
	// ErrProtected: the action would touch a PROTECTED step. This denial is
	// the invariant I1 firing correctly.
	ErrProtected = errors.New("contracts: action would harm a PROTECTED step")
	// ErrHostNotEmpty: host termination requested while steps remain.
	ErrHostNotEmpty = errors.New("contracts: host still runs steps")
	// ErrBudgetExhausted: the step's requeue budget is spent.
	ErrBudgetExhausted = errors.New("contracts: preemption budget exhausted")
	// ErrTicketInvalid: unknown, expired, or already-redeemed ticket.
	ErrTicketInvalid = errors.New("contracts: ticket invalid")
	// ErrUnknownHost: the target host is not in the placement view.
	ErrUnknownHost = errors.New("contracts: unknown host")
	// ErrReceiptMismatch: a receipt does not cover the attempted operation.
	ErrReceiptMismatch = errors.New("contracts: receipt does not cover operation")
)

// PlacementView is the guard's authoritative window onto what runs where.
// Implementations must reflect in-flight placements (a step travelling
// toward a host counts as on it) — optimism here is how builds die.
type PlacementView interface {
	// StepsOn returns every step placed on or in flight to host.
	StepsOn(host core.HostID) []core.Step
	// HostExists reports whether the host is known to the inventory ledger.
	HostExists(host core.HostID) bool
}

// BudgetView answers whether a step has requeue budget left (feature 7:
// strict retry budgets).
type BudgetView interface {
	// RemainingRequeues returns how many more times the step may be
	// preempted-and-requeued.
	RemainingRequeues(step core.StepID) int
}

// Capabilities declares which contract machinery is present in this build.
type Capabilities struct {
	// Checkpoint reports whether a checkpoint engine exists. v1 ships
	// without one, so CHECKPOINTABLE degrades to RESTARTABLE exactly as
	// design §4.4 permits; the degradation is tested behavior.
	Checkpoint bool
}

// Effective returns the contract level the guard enforces for c given the
// build's capabilities: without a checkpoint engine, CHECKPOINTABLE is
// treated as RESTARTABLE (budgeted requeue instead of migrate).
func (cap Capabilities) Effective(c core.Contract) core.Contract {
	if c == CHECKPOINTABLE && !cap.Checkpoint {
		return RESTARTABLE
	}
	return c
}

// Ticket is a single-use, clock-bounded authorization for one destructive
// action on one target. Only Guard mints valid tickets; the zero value and
// any copy constructed elsewhere are permanently invalid.
type Ticket struct {
	id      uint64
	action  Action
	host    core.HostID
	step    core.StepID
	expires time.Time
}

// Receipt is proof that a ticket was redeemed — re-validated at execution
// time and consumed. Destructive ports require it.
type Receipt struct {
	valid  bool
	action Action
	host   core.HostID
	step   core.StepID
}

// Covers reports whether the receipt authorizes exactly this action on this
// host. Providers must call this (or MustCover) before any destructive call.
func (r *Receipt) Covers(a Action, host core.HostID) bool {
	return r != nil && r.valid && r.action == a && r.host == host
}

// Step returns the step a PreemptStep receipt covers.
func (r *Receipt) Step() core.StepID {
	if r == nil {
		return ""
	}
	return r.step
}

// MustCover returns ErrReceiptMismatch unless r covers (a, host). It is the
// one-line check every destructive implementation performs at its boundary.
func MustCover(r *Receipt, a Action, host core.HostID) error {
	if !r.Covers(a, host) {
		return fmt.Errorf("%w: need %s on %s", ErrReceiptMismatch, a, host)
	}
	return nil
}

// Guard is the N2 enforcement point. One instance guards one cell's
// actuation path; it is not safe for concurrent use and is driven from the
// single control loop, which is itself part of the guarantee (no
// check-then-act races inside a single-threaded loop).
type Guard struct {
	clk    clock.Clock
	view   PlacementView
	budget BudgetView
	rec    recorder.Recorder
	caps   Capabilities

	nextID uint64
	issued map[uint64]Ticket
}

// NewGuard wires the guard to its authoritative views. rec receives a
// KindGuardDenial record for every refusal (N5: denials are decisions too).
func NewGuard(clk clock.Clock, view PlacementView, budget BudgetView, rec recorder.Recorder, caps Capabilities) *Guard {
	return &Guard{clk: clk, view: view, budget: budget, rec: rec, caps: caps, issued: make(map[uint64]Ticket)}
}

type denialPayload struct {
	Action Action      `json:"action"`
	Host   core.HostID `json:"host"`
	Step   core.StepID `json:"step,omitempty"`
	Reason string      `json:"reason"`
}

func (g *Guard) deny(a Action, host core.HostID, step core.StepID, cause error) error {
	g.rec.Record(recorder.KindGuardDenial, denialPayload{Action: a, Host: host, Step: step, Reason: cause.Error()})
	return cause
}

// AuthorizeHostTermination mints a ticket to terminate host, or explains the
// refusal. Termination is authorized only for hosts with zero steps placed
// or in flight — of any contract level. N2: the empty-host rule means no
// reordering of checks can ever expose a PROTECTED step to this path.
func (g *Guard) AuthorizeHostTermination(host core.HostID) (*Ticket, error) {
	if !g.view.HostExists(host) {
		return nil, g.deny(TerminateHost, host, "", fmt.Errorf("%w: %s", ErrUnknownHost, host))
	}
	steps := g.view.StepsOn(host)
	if len(steps) > 0 {
		for _, s := range steps {
			if g.caps.Effective(s.Contract) == PROTECTED {
				return nil, g.deny(TerminateHost, host, s.ID, fmt.Errorf("%w: %s on %s", ErrProtected, s.ID, host))
			}
		}
		return nil, g.deny(TerminateHost, host, steps[0].ID, fmt.Errorf("%w: %d steps on %s", ErrHostNotEmpty, len(steps), host))
	}
	return g.mint(TerminateHost, host, ""), nil
}

// AuthorizePreemption mints a ticket to kill one sandbox and requeue its
// step. PROTECTED (including CHECKPOINTABLE degraded only as far as
// RESTARTABLE — degradation never reaches PROTECTED semantics loss) is
// always refused; requeue budget must remain (feature 7).
func (g *Guard) AuthorizePreemption(host core.HostID, step core.Step) (*Ticket, error) {
	if g.caps.Effective(step.Contract) == PROTECTED {
		return nil, g.deny(PreemptStep, host, step.ID, fmt.Errorf("%w: %s", ErrProtected, step.ID))
	}
	if g.budget.RemainingRequeues(step.ID) <= 0 {
		return nil, g.deny(PreemptStep, host, step.ID, fmt.Errorf("%w: %s", ErrBudgetExhausted, step.ID))
	}
	return g.mint(PreemptStep, host, step.ID), nil
}

func (g *Guard) mint(a Action, host core.HostID, step core.StepID) *Ticket {
	g.nextID++
	t := Ticket{id: g.nextID, action: a, host: host, step: step, expires: g.clk.Now().Add(TicketTTL)}
	g.issued[t.id] = t
	return &t
}

// Redeem re-validates a ticket at execution time and consumes it, returning
// the receipt destructive ports require. Re-validation matters: placement
// may have changed between authorization and actuation, and the fresher
// truth always wins (N2).
func (g *Guard) Redeem(t *Ticket) (*Receipt, error) {
	if t == nil {
		return nil, ErrTicketInvalid
	}
	stored, ok := g.issued[t.id]
	if !ok || stored != *t {
		return nil, fmt.Errorf("%w: unknown or altered", ErrTicketInvalid)
	}
	delete(g.issued, t.id) // single-use, even if re-validation fails below
	if g.clk.Now().After(stored.expires) {
		return nil, fmt.Errorf("%w: expired", ErrTicketInvalid)
	}
	if stored.action == TerminateHost {
		if steps := g.view.StepsOn(stored.host); len(steps) > 0 {
			return nil, g.deny(TerminateHost, stored.host, steps[0].ID,
				fmt.Errorf("%w: %d steps arrived since authorization", ErrHostNotEmpty, len(steps)))
		}
	}
	if stored.action == PreemptStep {
		for _, s := range g.view.StepsOn(stored.host) {
			if s.ID == stored.step && g.caps.Effective(s.Contract) == PROTECTED {
				return nil, g.deny(PreemptStep, stored.host, s.ID, fmt.Errorf("%w: %s", ErrProtected, s.ID))
			}
		}
	}
	return &Receipt{valid: true, action: stored.action, host: stored.host, step: stored.step}, nil
}

// Outstanding reports unredeemed ticket count (metrics/debug).
func (g *Guard) Outstanding() int { return len(g.issued) }
