// Package contracts enforces the interruptibility contract system (§4.4, F5)
// and is the single choke point for N2: no Buildflow code path may terminate
// a host or preempt a sandbox without authorization minted here, and nothing
// is ever minted for an action that could harm a PROTECTED step.
//
// The guarantee is structural, not conventional, at every stage of the
// action's life:
//
//	Authorize → Ticket   (single-use, clock-bounded, view-checked at mint)
//	Redeem    → Receipt  (re-validated against the live view, ticket consumed)
//	Spend     → provider (receipt is single-spend and expires seconds later)
//
// Tickets and receipts have unexported pointer state, so no other package
// can construct, copy-to-revive, or replay a valid one.
package contracts

import (
	"errors"
	"fmt"
	"sort"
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

// Action is the kind of destructive operation an authorization covers.
type Action string

// The only two destructive actions Buildflow can take. Host termination is
// authorized exclusively for empty hosts: Buildflow never terminates a host
// with any running step; RESTARTABLE work is preempted per sandbox first,
// under budget, and only an empty host may then be terminated (N2).
const (
	// TerminateHost destroys an empty Tier-1 host. Stopping a host for the
	// warm-resume tier goes through the same authorization: the safety
	// property (host must be empty) is identical.
	TerminateHost Action = "terminate-host"
	// PreemptStep kills one sandbox whose step is requeue-safe.
	PreemptStep Action = "preempt-step"
)

// TicketTTL is how long a minted ticket stays redeemable. Long enough for an
// actuation round-trip, short enough that stale intent dies (N2).
const TicketTTL = 2 * time.Minute

// ReceiptTTL is how long a redeemed receipt stays spendable. One provider
// call, issued immediately — a receipt that waits out a retry backoff is a
// receipt for a world that no longer exists.
const ReceiptTTL = 30 * time.Second

// Sentinel errors callers branch on.
var (
	// ErrProtected: the action would touch a PROTECTED step. This denial is
	// the invariant I1 firing correctly.
	ErrProtected = errors.New("contracts: action would harm a PROTECTED step")
	// ErrHostNotEmpty: host termination requested while steps remain.
	ErrHostNotEmpty = errors.New("contracts: host still runs steps")
	// ErrBudgetExhausted: the step's requeue budget (including budget
	// reserved by outstanding tickets) is spent.
	ErrBudgetExhausted = errors.New("contracts: preemption budget exhausted")
	// ErrTicketInvalid: unknown, expired, altered, or already-redeemed ticket.
	ErrTicketInvalid = errors.New("contracts: ticket invalid")
	// ErrUnknownHost: the target host is not in the placement view.
	ErrUnknownHost = errors.New("contracts: unknown host")
	// ErrStepNotPlaced: the step is not on the named host.
	ErrStepNotPlaced = errors.New("contracts: step not placed on host")
	// ErrReceiptMismatch: a receipt does not cover the attempted operation,
	// has expired, or was already spent.
	ErrReceiptMismatch = errors.New("contracts: receipt does not cover operation")
)

// PlacementView is the guard's authoritative window onto what runs where.
// Implementations must reflect in-flight placements (a step travelling
// toward a host counts as on it) — optimism here is how builds die. StepsOn
// must return steps in a deterministic order (I6).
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
// treated as RESTARTABLE (budgeted requeue instead of migrate). Contract
// values this build does not recognize are treated as PROTECTED — the
// safety kernel fails closed, never open.
func (cap Capabilities) Effective(c core.Contract) core.Contract {
	switch c {
	case PROTECTED:
		return PROTECTED
	case RESTARTABLE:
		return RESTARTABLE
	case CHECKPOINTABLE:
		if !cap.Checkpoint {
			return RESTARTABLE
		}
		return CHECKPOINTABLE
	default:
		return PROTECTED
	}
}

// Ticket is a single-use, clock-bounded authorization for one destructive
// action on one target. Only Guard mints valid tickets; the zero value and
// any value constructed elsewhere are permanently invalid.
type Ticket struct {
	id      uint64
	action  Action
	host    core.HostID
	step    core.StepID
	expires time.Time
}

type receiptState struct {
	spent   bool
	action  Action
	host    core.HostID
	step    core.StepID
	expires time.Time
	clk     clock.Clock
}

// Receipt is proof that a ticket was redeemed — re-validated at execution
// time. It is single-spend and expires ReceiptTTL after redemption; copying
// a Receipt copies a pointer to the same spend state, so a copy cannot
// revive a spent or expired receipt.
type Receipt struct {
	s *receiptState
}

// Covers reports whether the receipt currently authorizes this action on
// this host: matching, unspent, and unexpired. It does not consume the
// receipt; destructive implementations call Spend, which does.
func (r *Receipt) Covers(a Action, host core.HostID) bool {
	if r == nil || r.s == nil || r.s.spent {
		return false
	}
	if r.s.clk.Now().After(r.s.expires) {
		return false
	}
	return r.s.action == a && r.s.host == host
}

// Step returns the step a PreemptStep receipt covers.
func (r *Receipt) Step() core.StepID {
	if r == nil || r.s == nil {
		return ""
	}
	return r.s.step
}

// Spend atomically validates and consumes the receipt for exactly one
// destructive call. Every provider implementation calls this at its
// boundary, immediately before acting; a second call — from a retry, a
// copy, or another code path — fails.
func Spend(r *Receipt, a Action, host core.HostID) error {
	if !r.Covers(a, host) {
		return fmt.Errorf("%w: need %s on %s", ErrReceiptMismatch, a, host)
	}
	r.s.spent = true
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
	// reserved counts outstanding preemption tickets per step, so two
	// planners cannot double-spend one budget unit (feature 7).
	reserved map[core.StepID]int
}

// NewGuard wires the guard to its authoritative views. rec receives a
// KindGuardDenial record for every refusal (N5: denials are decisions too).
func NewGuard(clk clock.Clock, view PlacementView, budget BudgetView, rec recorder.Recorder, caps Capabilities) *Guard {
	return &Guard{
		clk: clk, view: view, budget: budget, rec: rec, caps: caps,
		issued:   make(map[uint64]Ticket),
		reserved: make(map[core.StepID]int),
	}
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

// sweep drops expired tickets and releases their budget reservations, so
// authorize-then-replan cycles cannot leak state (soak_week) or pin budget.
func (g *Guard) sweep() {
	now := g.clk.Now()
	var drop []uint64
	for id, t := range g.issued {
		if now.After(t.expires) {
			drop = append(drop, id)
		}
	}
	sort.Slice(drop, func(i, j int) bool { return drop[i] < drop[j] })
	for _, id := range drop {
		g.release(g.issued[id])
		delete(g.issued, id)
	}
}

// release returns a ticket's budget reservation, if any.
func (g *Guard) release(t Ticket) {
	if t.action != PreemptStep {
		return
	}
	if g.reserved[t.step] > 1 {
		g.reserved[t.step]--
	} else {
		delete(g.reserved, t.step)
	}
}

// stepsOnSorted returns the view's placements in guaranteed-deterministic
// order regardless of the implementation (I6 defense in depth).
func (g *Guard) stepsOnSorted(host core.HostID) []core.Step {
	steps := g.view.StepsOn(host)
	sort.Slice(steps, func(i, j int) bool { return steps[i].ID < steps[j].ID })
	return steps
}

// AuthorizeHostTermination mints a ticket to terminate (or stop) host, or
// explains the refusal. Termination is authorized only for hosts with zero
// steps placed or in flight — of any contract level. N2: the empty-host
// rule means no reordering of checks can ever expose a PROTECTED step to
// this path.
func (g *Guard) AuthorizeHostTermination(host core.HostID) (*Ticket, error) {
	g.sweep()
	if !g.view.HostExists(host) {
		return nil, g.deny(TerminateHost, host, "", fmt.Errorf("%w: %s", ErrUnknownHost, host))
	}
	steps := g.stepsOnSorted(host)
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
// step. The caller's step value is an identifier only: the contract level
// is read from the placement view, never trusted from the caller. Denied
// when the host is unknown, the step is not placed there, its effective
// contract is PROTECTED, or no unreserved requeue budget remains.
func (g *Guard) AuthorizePreemption(host core.HostID, step core.Step) (*Ticket, error) {
	g.sweep()
	if !g.view.HostExists(host) {
		return nil, g.deny(PreemptStep, host, step.ID, fmt.Errorf("%w: %s", ErrUnknownHost, host))
	}
	placed, ok := g.findStep(host, step.ID)
	if !ok {
		return nil, g.deny(PreemptStep, host, step.ID, fmt.Errorf("%w: %s on %s", ErrStepNotPlaced, step.ID, host))
	}
	if g.caps.Effective(placed.Contract) == PROTECTED {
		return nil, g.deny(PreemptStep, host, step.ID, fmt.Errorf("%w: %s", ErrProtected, step.ID))
	}
	if g.budget.RemainingRequeues(step.ID)-g.reserved[step.ID] <= 0 {
		return nil, g.deny(PreemptStep, host, step.ID, fmt.Errorf("%w: %s", ErrBudgetExhausted, step.ID))
	}
	g.reserved[step.ID]++
	return g.mint(PreemptStep, host, step.ID), nil
}

func (g *Guard) findStep(host core.HostID, id core.StepID) (core.Step, bool) {
	for _, s := range g.stepsOnSorted(host) {
		if s.ID == id {
			return s, true
		}
	}
	return core.Step{}, false
}

func (g *Guard) mint(a Action, host core.HostID, step core.StepID) *Ticket {
	g.nextID++
	t := Ticket{id: g.nextID, action: a, host: host, step: step, expires: g.clk.Now().Add(TicketTTL)}
	g.issued[t.id] = t
	return &t
}

// Redeem re-validates a ticket at execution time and consumes it, returning
// the short-lived receipt destructive ports require. Re-validation denies
// on absent information — an unknown host or an unplaced step is a refusal,
// never an approval: the guard fails closed (N2).
func (g *Guard) Redeem(t *Ticket) (*Receipt, error) {
	if t == nil {
		return nil, g.deny("", "", "", fmt.Errorf("%w: nil", ErrTicketInvalid))
	}
	stored, ok := g.issued[t.id]
	if !ok || stored != *t {
		return nil, g.deny(t.action, t.host, t.step, fmt.Errorf("%w: unknown or altered", ErrTicketInvalid))
	}
	delete(g.issued, t.id) // single-use, even if re-validation fails below
	g.release(stored)
	if g.clk.Now().After(stored.expires) {
		return nil, g.deny(stored.action, stored.host, stored.step, fmt.Errorf("%w: expired", ErrTicketInvalid))
	}
	if !g.view.HostExists(stored.host) {
		return nil, g.deny(stored.action, stored.host, stored.step, fmt.Errorf("%w: %s", ErrUnknownHost, stored.host))
	}
	switch stored.action {
	case TerminateHost:
		if steps := g.stepsOnSorted(stored.host); len(steps) > 0 {
			return nil, g.deny(TerminateHost, stored.host, steps[0].ID,
				fmt.Errorf("%w: %d steps arrived since authorization", ErrHostNotEmpty, len(steps)))
		}
	case PreemptStep:
		placed, ok := g.findStep(stored.host, stored.step)
		if !ok {
			return nil, g.deny(PreemptStep, stored.host, stored.step,
				fmt.Errorf("%w: %s on %s", ErrStepNotPlaced, stored.step, stored.host))
		}
		if g.caps.Effective(placed.Contract) == PROTECTED {
			return nil, g.deny(PreemptStep, stored.host, placed.ID, fmt.Errorf("%w: %s", ErrProtected, placed.ID))
		}
		if g.budget.RemainingRequeues(stored.step) <= 0 {
			return nil, g.deny(PreemptStep, stored.host, stored.step, fmt.Errorf("%w: %s", ErrBudgetExhausted, stored.step))
		}
	}
	return &Receipt{s: &receiptState{
		action:  stored.action,
		host:    stored.host,
		step:    stored.step,
		expires: g.clk.Now().Add(ReceiptTTL),
		clk:     g.clk,
	}}, nil
}

// Outstanding reports unredeemed, unexpired ticket count (metrics/debug).
func (g *Guard) Outstanding() int {
	g.sweep()
	return len(g.issued)
}
