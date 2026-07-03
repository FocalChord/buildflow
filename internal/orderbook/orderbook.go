// Package orderbook is Buildflow's truthful capacity ledger (I2) and the
// structural answer to the production ICE-windup incident (§4.8): an ASG
// wound its desired count to 600 against ~100 running instances because
// "desired" was a free-floating knob. Here there is no such knob. Capacity
// is asked for through explicit orders; the book enforces, by construction:
//
//   - the ask never exceeds the inventory gap (no windup),
//   - every unit of capacity is accounted exactly once (no duplicates),
//   - cancelling an order shrinks the ask immediately,
//   - stalled orders die at their deadline instead of haunting the ledger.
//
// The book is the only path between "we want N hosts" and a provider call.
package orderbook

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// Sentinel errors callers branch on.
var (
	// ErrOverAsk: placing the order would push outstanding beyond the
	// inventory gap — the exact windup the incident exhibited.
	ErrOverAsk = errors.New("orderbook: order exceeds inventory gap")
	// ErrUnknownOrder: no such order in this book.
	ErrUnknownOrder = errors.New("orderbook: unknown order")
	// ErrOrderClosed: the order is no longer live.
	ErrOrderClosed = errors.New("orderbook: order closed")
	// ErrDuplicateFill: this host was already counted (I2: duplicates impossible).
	ErrDuplicateFill = errors.New("orderbook: duplicate fill")
	// ErrBadQuantity: non-positive order quantity.
	ErrBadQuantity = errors.New("orderbook: quantity must be positive")
)

// State is an order's lifecycle state.
type State string

// Order states. Open orders contribute their remaining ask to outstanding;
// every other state contributes zero.
const (
	StateOpen      State = "open"
	StateFilled    State = "filled"    // fully delivered
	StateCancelled State = "cancelled" // ask withdrawn by the controller
	StateFailed    State = "failed"    // provider refused (ICE, quota, ...)
	StateExpired   State = "expired"   // stalled past deadline, auto-cancelled
)

// Attempt names the fallback-chain rung an order was placed on (N4).
type Attempt struct {
	InstanceType string    `json:"instance_type"`
	Zone         string    `json:"zone"`
	Lane         core.Lane `json:"lane"`
	// Rung is the 0-based position in the pool's fallback chain.
	Rung int `json:"rung"`
}

// Order is one capacity ask handed to a provider.
type Order struct {
	ID core.OrderID `json:"id"`
	// Seq is the per-pool placement sequence; ordering semantics (oldest
	// first, newest-first shrink) compare Seq, never ID strings.
	Seq      int          `json:"seq"`
	Pool     core.PoolKey `json:"pool"`
	Quantity int          `json:"quantity"`
	Filled   int          `json:"filled"`
	State    State        `json:"state"`
	Attempt  Attempt      `json:"attempt"`
	PlacedAt time.Time    `json:"placed_at"`
	// Deadline is the stall bound: an open order not fully filled by this
	// instant is expired by Tick and its remaining ask released.
	Deadline time.Time `json:"deadline"`
	// ProviderRef is the provider-side identifier (fleet request ID, ...).
	ProviderRef string `json:"provider_ref,omitempty"`
	FailReason  string `json:"fail_reason,omitempty"`
}

// Remaining is the order's live contribution to the outstanding ask.
func (o *Order) Remaining() int {
	if o.State != StateOpen {
		return 0
	}
	return o.Quantity - o.Filled
}

// Live reports whether the order still holds ask in the book.
func (o *Order) Live() bool { return o.State == StateOpen }

type pool struct {
	target  int
	orders  map[core.OrderID]*Order
	running map[core.HostID]bool
	seq     int
}

func newPool() *pool {
	return &pool{
		orders:  make(map[core.OrderID]*Order),
		running: make(map[core.HostID]bool),
	}
}

func (p *pool) outstanding() int {
	n := 0
	for _, o := range p.orders {
		n += o.Remaining()
	}
	return n
}

// Book is the order book across pools. It is not safe for concurrent use:
// it is owned by the single control loop, which is part of the determinism
// story (I6).
type Book struct {
	clk   clock.Clock
	rec   recorder.Recorder
	pools map[core.PoolKey]*pool
	// filled holds every host ID ever credited through an order fill,
	// across ALL pools: HostIDs are globally unique, so a replayed or
	// mis-attributed fill event can never double-count (I2).
	filled map[core.HostID]bool
	// credited maps a currently-running host to its pool, so a host can
	// never be live capacity in two pools at once (I2), while a host that
	// leaves and returns (stop/resume, feature 4) can be re-credited
	// truthfully via AdoptHost.
	credited map[core.HostID]core.PoolKey
}

// New returns an empty book recording transitions to rec.
func New(clk clock.Clock, rec recorder.Recorder) *Book {
	return &Book{
		clk: clk, rec: rec,
		pools:    make(map[core.PoolKey]*pool),
		filled:   make(map[core.HostID]bool),
		credited: make(map[core.HostID]core.PoolKey),
	}
}

func (b *Book) pool(k core.PoolKey) *pool {
	p, ok := b.pools[k]
	if !ok {
		p = newPool()
		b.pools[k] = p
	}
	return p
}

// peek returns the pool if it exists without allocating one: read-only
// accessors must not grow state (soak_week: no leaks from probes).
func (b *Book) peek(k core.PoolKey) *pool { return b.pools[k] }

// SetTarget records the controller's desired host count for the pool and
// immediately cancels any ask the new target no longer justifies, returning
// the cancelled orders. The no-windup invariant holds after every book
// operation, not just at audit time (I2).
func (b *Book) SetTarget(k core.PoolKey, n int) []Order {
	if n < 0 {
		n = 0
	}
	b.pool(k).target = n
	return b.shrink(k, "shrink to target")
}

// Target returns the pool's current target.
func (b *Book) Target(k core.PoolKey) int {
	if p := b.peek(k); p != nil {
		return p.target
	}
	return 0
}

// Running returns the number of hosts credited to the pool.
func (b *Book) Running(k core.PoolKey) int {
	if p := b.peek(k); p != nil {
		return len(p.running)
	}
	return 0
}

// Outstanding returns the pool's live ask: Σ Remaining over open orders.
func (b *Book) Outstanding(k core.PoolKey) int {
	if p := b.peek(k); p != nil {
		return p.outstanding()
	}
	return 0
}

// Gap returns target − running − outstanding: how much more the pool may
// ask for. Negative means the pool holds or expects surplus.
func (b *Book) Gap(k core.PoolKey) int {
	if p := b.peek(k); p != nil {
		return p.target - len(p.running) - p.outstanding()
	}
	return 0
}

type orderPayload struct {
	Order Order  `json:"order"`
	Note  string `json:"note,omitempty"`
}

// Place opens an order for qty hosts on the given fallback attempt, with a
// stall deadline. It refuses quantities beyond the current gap (ErrOverAsk):
// outstanding ≤ inventory gap is enforced here, at every single entry point,
// which is what makes the ICE windup structurally impossible. The returned
// Order is a copy: book state changes only through book methods.
func (b *Book) Place(k core.PoolKey, qty int, attempt Attempt, deadline time.Time) (Order, error) {
	if qty <= 0 {
		return Order{}, fmt.Errorf("%w: %d", ErrBadQuantity, qty)
	}
	p := b.pool(k)
	if gap := b.Gap(k); qty > gap {
		return Order{}, fmt.Errorf("%w: qty %d > gap %d (target %d, running %d, outstanding %d)",
			ErrOverAsk, qty, gap, p.target, len(p.running), p.outstanding())
	}
	p.seq++
	o := &Order{
		ID:       core.OrderID(fmt.Sprintf("%s/o%09d", k, p.seq)),
		Seq:      p.seq,
		Pool:     k,
		Quantity: qty,
		State:    StateOpen,
		Attempt:  attempt,
		PlacedAt: b.clk.Now(),
		Deadline: deadline,
	}
	p.orders[o.ID] = o
	b.rec.Record(recorder.KindOrderPlaced, orderPayload{Order: *o})
	return *o, nil
}

// SetProviderRef attaches the provider-side identifier once known.
func (b *Book) SetProviderRef(k core.PoolKey, id core.OrderID, ref string) error {
	o, err := b.get(k, id)
	if err != nil {
		return err
	}
	o.ProviderRef = ref
	return nil
}

func (b *Book) get(k core.PoolKey, id core.OrderID) (*Order, error) {
	p := b.peek(k)
	if p == nil {
		return nil, fmt.Errorf("%w: %s", ErrUnknownOrder, id)
	}
	o, ok := p.orders[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownOrder, id)
	}
	return o, nil
}

// Fill credits one delivered host against an order. Duplicate host IDs are
// rejected globally, no matter which pool, order, or replay delivered them
// (I2: HostIDs are unique; an order fill happens at most once per host,
// ever — hosts that return after stop/resume come back via AdoptHost). A
// fill on a no-longer-open order (a cancelled ask the provider delivered
// anyway) is still credited to running — the host exists, the ledger tells
// the truth — and reported via ErrOrderClosed so the caller can reconcile
// surplus.
func (b *Book) Fill(k core.PoolKey, id core.OrderID, host core.HostID) error {
	p := b.pool(k)
	o, err := b.get(k, id)
	if err != nil {
		return err
	}
	if b.filled[host] || b.isCredited(host) {
		return fmt.Errorf("%w: host %s", ErrDuplicateFill, host)
	}
	b.filled[host] = true
	b.credited[host] = k
	p.running[host] = true
	if !o.Live() {
		b.rec.Record(recorder.KindOrderFill, orderPayload{Order: *o, Note: "late fill after close; host " + string(host) + " credited as surplus"})
		b.shrink(k, "late fill consumed gap")
		return fmt.Errorf("%w: %s (host %s credited)", ErrOrderClosed, id, host)
	}
	o.Filled++
	if o.Filled == o.Quantity {
		o.State = StateFilled
	}
	b.rec.Record(recorder.KindOrderFill, orderPayload{Order: *o, Note: string(host)})
	return nil
}

// Cancel withdraws an order's remaining ask immediately (I2: cancel shrinks
// the ask). Cancelling a non-open order is a no-op, not an error: cancel
// races fill in the real world and idempotency is the only sane semantics.
func (b *Book) Cancel(k core.PoolKey, id core.OrderID) error {
	o, err := b.get(k, id)
	if err != nil {
		return err
	}
	if !o.Live() {
		return nil
	}
	o.State = StateCancelled
	b.rec.Record(recorder.KindOrderCancelled, orderPayload{Order: *o})
	return nil
}

// Fail closes an order the provider refused (ICE, quota, throttle), releasing
// its remaining ask so the fallback chain can re-place it (N4) — within the
// same decision, never behind a stalled lock.
func (b *Book) Fail(k core.PoolKey, id core.OrderID, reason string) error {
	o, err := b.get(k, id)
	if err != nil {
		return err
	}
	if !o.Live() {
		return fmt.Errorf("%w: %s", ErrOrderClosed, id)
	}
	o.State = StateFailed
	o.FailReason = reason
	b.rec.Record(recorder.KindOrderFailed, orderPayload{Order: *o, Note: reason})
	return nil
}

// Tick expires every open order past its deadline and returns them, oldest
// first, so the controller re-places the ask down the fallback chain.
// "Stalled orders cancelled at deadline" is the anti-ghost-ask rule from the
// ICE scenario. State changes and recorder writes happen in sorted order:
// recorder bytes are part of the determinism hash (I6), so map iteration
// must never reach them.
func (b *Book) Tick(k core.PoolKey) []Order {
	p := b.peek(k)
	if p == nil {
		return nil
	}
	now := b.clk.Now()
	var stalled []*Order
	for _, o := range p.orders {
		if o.Live() && now.After(o.Deadline) {
			stalled = append(stalled, o)
		}
	}
	sort.Slice(stalled, func(i, j int) bool { return stalled[i].Seq < stalled[j].Seq })
	expired := make([]Order, 0, len(stalled))
	for _, o := range stalled {
		o.State = StateExpired
		expired = append(expired, *o)
		b.rec.Record(recorder.KindOrderCancelled, orderPayload{Order: *o, Note: "expired at deadline"})
	}
	return expired
}

// shrink cancels open orders, newest first, until outstanding fits inside
// max(0, target−running). Newest-first preserves the orders most likely to
// be near delivery.
func (b *Book) shrink(k core.PoolKey, note string) []Order {
	p := b.pool(k)
	allowed := p.target - len(p.running)
	if allowed < 0 {
		allowed = 0
	}
	var open []*Order
	for _, o := range p.orders {
		if o.Live() {
			open = append(open, o)
		}
	}
	// Deterministic order (I6): newest first by placement sequence.
	sort.Slice(open, func(i, j int) bool { return open[i].Seq > open[j].Seq })
	var cancelled []Order
	excess := p.outstanding() - allowed
	for _, o := range open {
		if excess <= 0 {
			break
		}
		excess -= o.Remaining()
		o.State = StateCancelled
		cancelled = append(cancelled, *o)
		b.rec.Record(recorder.KindOrderCancelled, orderPayload{Order: *o, Note: note})
	}
	return cancelled
}

// isCredited reports whether host is currently live capacity in any pool.
func (b *Book) isCredited(host core.HostID) bool {
	_, ok := b.credited[host]
	return ok
}

// HostGone removes a host from running (terminated, reclaimed, stopped, or
// lost). Unknown hosts are ignored: provider reconciliation may report
// departures the book never credited. A gone host may later return through
// AdoptHost (stop/resume, feature 4) but never through a Fill replay.
func (b *Book) HostGone(k core.PoolKey, host core.HostID) {
	if p := b.peek(k); p != nil {
		delete(p.running, host)
	}
	if b.credited[host] == k {
		delete(b.credited, host)
	}
}

// AdoptHost credits a host the book did not order into running capacity:
// reconciliation discovering pre-existing capacity, or a stopped host
// resuming (feature 4). Truthfulness beats tidiness: if the world has a
// live host, the ledger has a live host — and any ask the adoption makes
// redundant is cancelled at once. Adopting a host that is already live
// capacity anywhere is a no-op (I2: never counted twice).
func (b *Book) AdoptHost(k core.PoolKey, host core.HostID) {
	if b.isCredited(host) {
		return
	}
	b.credited[host] = k
	b.pool(k).running[host] = true
	b.shrink(k, "adopted host consumed gap")
}

// OpenOrders returns the pool's live orders, oldest first.
func (b *Book) OpenOrders(k core.PoolKey) []Order {
	p := b.peek(k)
	if p == nil {
		return nil
	}
	var out []Order
	for _, o := range p.orders {
		if o.Live() {
			out = append(out, *o)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

// Pools returns every pool key the book has seen, in deterministic order.
func (b *Book) Pools() []core.PoolKey {
	keys := make([]core.PoolKey, 0, len(b.pools))
	for k := range b.pools {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	return keys
}

// Audit verifies I2 across every pool and returns the first violation:
//   - outstanding equals Σ Remaining over open orders (internal truth),
//   - outstanding never exceeds max(0, target − running) (no windup),
//   - no order over-filled, no negative quantities.
//
// Scenario runners call this on every tick; it must stay cheap.
func (b *Book) Audit() error {
	for _, k := range b.Pools() {
		p := b.pools[k]
		orders := make([]*Order, 0, len(p.orders))
		for _, o := range p.orders {
			orders = append(orders, o)
		}
		// Deterministic scan order: which corrupt order an audit names must
		// not depend on map iteration (I6 — the breach payload is recorded).
		sort.Slice(orders, func(i, j int) bool { return orders[i].Seq < orders[j].Seq })
		sum := 0
		for _, o := range orders {
			if o.Filled > o.Quantity || o.Quantity <= 0 || o.Filled < 0 {
				return fmt.Errorf("orderbook audit: pool %s order %s corrupt: qty %d filled %d", k, o.ID, o.Quantity, o.Filled)
			}
			sum += o.Remaining()
		}
		allowed := p.target - len(p.running)
		if allowed < 0 {
			allowed = 0
		}
		if sum > allowed {
			return fmt.Errorf("orderbook audit: pool %s outstanding %d exceeds gap %d (target %d, running %d) — windup (I2)",
				k, sum, allowed, p.target, len(p.running))
		}
	}
	return nil
}
