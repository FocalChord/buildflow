package orderbook_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

var (
	t0 = time.Date(2026, 3, 2, 8, 55, 0, 0, time.UTC)
	pk = core.PoolKey{Cell: "cell-a", Tier: core.Tier4x, Arch: core.ArchARM64, Lane: core.LaneOnDemand}
)

func newBook() (*orderbook.Book, *clock.Virtual) {
	clk := clock.NewVirtual(t0)
	return orderbook.New(clk, recorder.Nop{}), clk
}

func mustPlace(t *testing.T, b *orderbook.Book, qty int, deadline time.Time) *orderbook.Order {
	t.Helper()
	o, err := b.Place(pk, qty, orderbook.Attempt{InstanceType: "m7g.xlarge", Zone: "az1", Lane: core.LaneOnDemand}, deadline)
	if err != nil {
		t.Fatalf("Place(%d): %v", qty, err)
	}
	return o
}

func audit(t *testing.T, b *orderbook.Book) {
	t.Helper()
	if err := b.Audit(); err != nil {
		t.Fatalf("audit: %v", err)
	}
}

func TestPlaceWithinGapAndOverAskRejected(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 10)
	mustPlace(t, b, 6, t0.Add(time.Hour))
	if _, err := b.Place(pk, 5, orderbook.Attempt{}, t0.Add(time.Hour)); !errors.Is(err, orderbook.ErrOverAsk) {
		t.Fatalf("over-ask: err = %v, want ErrOverAsk", err)
	}
	mustPlace(t, b, 4, t0.Add(time.Hour)) // exactly the remaining gap
	if got := b.Gap(pk); got != 0 {
		t.Fatalf("gap = %d, want 0", got)
	}
	if _, err := b.Place(pk, 0, orderbook.Attempt{}, t0.Add(time.Hour)); !errors.Is(err, orderbook.ErrBadQuantity) {
		t.Fatalf("zero qty: err = %v, want ErrBadQuantity", err)
	}
	audit(t, b)
}

func TestFillMovesAskToRunningExactlyOnce(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 3)
	o := mustPlace(t, b, 3, t0.Add(time.Hour))
	for i := range 3 {
		if err := b.Fill(pk, o.ID, core.HostID(fmt.Sprintf("i-%d", i))); err != nil {
			t.Fatalf("fill %d: %v", i, err)
		}
		audit(t, b)
	}
	if b.Running(pk) != 3 || b.Outstanding(pk) != 0 {
		t.Fatalf("running %d outstanding %d, want 3/0", b.Running(pk), b.Outstanding(pk))
	}
	// I2: the same host can never be counted twice, by any order.
	o2Target := b.SetTarget(pk, 5)
	_ = o2Target
	o2 := mustPlace(t, b, 2, t0.Add(time.Hour))
	if err := b.Fill(pk, o2.ID, "i-0"); !errors.Is(err, orderbook.ErrDuplicateFill) {
		t.Fatalf("duplicate host: err = %v, want ErrDuplicateFill", err)
	}
	audit(t, b)
}

func TestCancelShrinksAskImmediately(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 10)
	o := mustPlace(t, b, 10, t0.Add(time.Hour))
	if err := b.Cancel(pk, o.ID); err != nil {
		t.Fatal(err)
	}
	if b.Outstanding(pk) != 0 {
		t.Fatalf("outstanding after cancel = %d, want 0 (I2: cancel shrinks the ask)", b.Outstanding(pk))
	}
	if err := b.Cancel(pk, o.ID); err != nil {
		t.Fatalf("cancel must be idempotent: %v", err)
	}
	audit(t, b)
}

func TestLateFillAfterCancelCreditsSurplusTruthfully(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 5)
	o := mustPlace(t, b, 5, t0.Add(time.Hour))
	if err := b.Cancel(pk, o.ID); err != nil {
		t.Fatal(err)
	}
	// The provider delivers anyway: the host exists, so the ledger says so.
	err := b.Fill(pk, o.ID, "i-late")
	if !errors.Is(err, orderbook.ErrOrderClosed) {
		t.Fatalf("late fill: err = %v, want ErrOrderClosed", err)
	}
	if b.Running(pk) != 1 {
		t.Fatalf("running = %d, want 1 (truthfulness beats tidiness)", b.Running(pk))
	}
	audit(t, b)
}

func TestFailReleasesAskForFallback(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 8)
	o := mustPlace(t, b, 8, t0.Add(time.Hour))
	if err := b.Fail(pk, o.ID, "InsufficientInstanceCapacity"); err != nil {
		t.Fatal(err)
	}
	if b.Gap(pk) != 8 {
		t.Fatalf("gap after ICE failure = %d, want 8 (N4: fallback within the same decision)", b.Gap(pk))
	}
	// The fallback re-place succeeds on the next rung.
	o2, err := b.Place(pk, 8, orderbook.Attempt{InstanceType: "m7g.2xlarge", Zone: "az2", Rung: 1}, t0.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if o2.Attempt.Rung != 1 {
		t.Fatalf("rung = %d, want 1", o2.Attempt.Rung)
	}
	audit(t, b)
}

func TestTickExpiresStalledOrdersAtDeadline(t *testing.T) {
	b, clk := newBook()
	b.SetTarget(pk, 6)
	o1 := mustPlace(t, b, 4, t0.Add(5*time.Minute))
	mustPlace(t, b, 2, t0.Add(time.Hour))
	clk.Advance(5*time.Minute + time.Second)
	expired := b.Tick(pk)
	if len(expired) != 1 || expired[0].ID != o1.ID {
		t.Fatalf("expired = %+v, want exactly %s", expired, o1.ID)
	}
	if b.Outstanding(pk) != 2 {
		t.Fatalf("outstanding = %d, want 2 (stalled ask released)", b.Outstanding(pk))
	}
	audit(t, b)
}

func TestSetTargetLowerCancelsNewestFirst(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 10)
	oOld := mustPlace(t, b, 5, t0.Add(time.Hour))
	mustPlace(t, b, 5, t0.Add(time.Hour))
	cancelled := b.SetTarget(pk, 5)
	if len(cancelled) != 1 {
		t.Fatalf("cancelled %d orders, want 1", len(cancelled))
	}
	if cancelled[0].ID == oOld.ID {
		t.Fatal("shrink must cancel newest first")
	}
	if b.Outstanding(pk) != 5 {
		t.Fatalf("outstanding = %d, want 5", b.Outstanding(pk))
	}
	audit(t, b)
}

func TestAdoptAndLoseHosts(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 2)
	mustPlace(t, b, 2, t0.Add(time.Hour))
	// Reconciliation finds two hosts we never ordered: ask must shrink.
	b.AdoptHost(pk, "i-found-1")
	b.AdoptHost(pk, "i-found-1") // duplicate no-op
	b.AdoptHost(pk, "i-found-2")
	if b.Running(pk) != 2 || b.Outstanding(pk) != 0 {
		t.Fatalf("running %d outstanding %d, want 2/0 after adoption shrink", b.Running(pk), b.Outstanding(pk))
	}
	b.HostGone(pk, "i-found-1")
	b.HostGone(pk, "i-unknown") // ignored
	if b.Running(pk) != 1 {
		t.Fatalf("running = %d, want 1", b.Running(pk))
	}
	audit(t, b)
}

// TestICEWindupIncidentRegression replays the production incident shape from
// design §4.8: a capacity drought where every order fails, the controller
// keeps wanting 100 hosts, and a naive scaler wound desired to 600. The book
// must keep the total ever-asked bounded by the gap at every step, and
// recovery must not produce a herd.
func TestICEWindupIncidentRegression(t *testing.T) {
	b, clk := newBook()
	b.SetTarget(pk, 100)

	// 20 rounds of drought: place → ICE → fallback re-place.
	for round := range 20 {
		open := b.OpenOrders(pk)
		for _, o := range open {
			if err := b.Fail(pk, o.ID, "InsufficientInstanceCapacity"); err != nil {
				t.Fatal(err)
			}
		}
		gap := b.Gap(pk)
		if gap != 100 {
			t.Fatalf("round %d: gap = %d, want 100 — the ask must never accumulate", round, gap)
		}
		if _, err := b.Place(pk, gap, orderbook.Attempt{Rung: round % 3}, clk.Now().Add(2*time.Minute)); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		// I2 at every tick: outstanding ≤ inventory gap.
		if b.Outstanding(pk) > 100-b.Running(pk) {
			t.Fatalf("round %d: outstanding %d exceeds gap — windup", round, b.Outstanding(pk))
		}
		audit(t, b)
		clk.Advance(3 * time.Minute)
		b.Tick(pk) // expire the stalled order if the provider never answered
	}

	// Capacity returns: the open ask fills, and the fill is bounded by the
	// one live order — no 600-vs-100 desire anywhere in the ledger.
	if b.Outstanding(pk) > 100 {
		t.Fatalf("outstanding %d > 100 after drought", b.Outstanding(pk))
	}
	open := b.OpenOrders(pk)
	if len(open) == 0 {
		// Last order expired; place the recovery ask.
		o, err := b.Place(pk, b.Gap(pk), orderbook.Attempt{}, clk.Now().Add(10*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		open = []orderbook.Order{*o}
	}
	for i := range open[0].Quantity {
		if err := b.Fill(pk, open[0].ID, core.HostID(fmt.Sprintf("i-rec-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if b.Running(pk) != 100 || b.Outstanding(pk) != 0 {
		t.Fatalf("after recovery: running %d outstanding %d, want 100/0", b.Running(pk), b.Outstanding(pk))
	}
	audit(t, b)
}
