package orderbook_test

// Regression tests for the adversarial review findings (docs/decisions/
// DR-0002): each test pins a specific reported hole shut.

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// B1: Tick's recorder writes must be byte-deterministic even when several
// orders expire in the same tick.
func TestTickRecorderBytesDeterministic(t *testing.T) {
	run := func() string {
		var buf bytes.Buffer
		clk := clock.NewVirtual(t0)
		s := recorder.NewStream(clk, &buf)
		b := orderbook.New(clk, s)
		b.SetTarget(pk, 30)
		for range 6 {
			if _, err := b.Place(pk, 5, orderbook.Attempt{}, t0.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(2 * time.Minute)
		b.Tick(pk) // six orders expire in one tick
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		return s.Hash()
	}
	h1, h2 := run(), run()
	if h1 != h2 {
		t.Fatalf("I6 violated: same operations produced different recorder bytes in Tick: %s vs %s", h1, h2)
	}
}

// B2: a host that leaves (stop/resume tier) must be re-creditable via
// AdoptHost — and still never double-creditable.
func TestHostReturnsAfterStopResume(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 1)
	o := mustPlace(t, b, 1, t0.Add(time.Hour))
	if err := b.Fill(pk, o.ID, "i-abc"); err != nil {
		t.Fatal(err)
	}
	// Host stopped for the warm-resume tier: not live capacity.
	b.HostGone(pk, "i-abc")
	if b.Running(pk) != 0 {
		t.Fatalf("running = %d, want 0 while stopped", b.Running(pk))
	}
	// Host resumes: reconciliation adopts it back. Truthfulness requires
	// the credit to succeed.
	b.AdoptHost(pk, "i-abc")
	if b.Running(pk) != 1 {
		t.Fatalf("running = %d, want 1 after resume (B2)", b.Running(pk))
	}
	// But never twice.
	b.AdoptHost(pk, "i-abc")
	if b.Running(pk) != 1 {
		t.Fatalf("running = %d after duplicate adopt, want 1", b.Running(pk))
	}
	// And a replayed order fill for the same host is still rejected.
	b.SetTarget(pk, 2)
	o2 := mustPlace(t, b, 1, t0.Add(time.Hour))
	if err := b.Fill(pk, o2.ID, "i-abc"); !errors.Is(err, orderbook.ErrDuplicateFill) {
		t.Fatalf("fill replay after resume: err = %v, want ErrDuplicateFill", err)
	}
	audit(t, b)
}

// B4: duplicate host IDs must be rejected across pools, not just within one.
func TestDuplicateHostRejectedAcrossPools(t *testing.T) {
	b, _ := newBook()
	pk2 := core.PoolKey{Cell: "cell-b", Tier: core.Tier1x, Arch: core.ArchAMD64, Lane: core.LaneSpot}
	b.SetTarget(pk, 1)
	b.SetTarget(pk2, 1)
	o1 := mustPlace(t, b, 1, t0.Add(time.Hour))
	o2, err := b.Place(pk2, 1, orderbook.Attempt{}, t0.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Fill(pk, o1.ID, "i-dup"); err != nil {
		t.Fatal(err)
	}
	if err := b.Fill(pk2, o2.ID, "i-dup"); !errors.Is(err, orderbook.ErrDuplicateFill) {
		t.Fatalf("cross-pool duplicate: err = %v, want ErrDuplicateFill (B4)", err)
	}
	// Adoption into a second pool while live in the first is also a no-op.
	b.AdoptHost(pk2, "i-dup")
	if b.Running(pk2) != 0 {
		t.Fatalf("pool2 running = %d, want 0: host is live in pool1", b.Running(pk2))
	}
	audit(t, b)
}

// C6: a rejected duplicate fill must leave running unchanged.
func TestDuplicateFillLeavesRunningUnchanged(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 2)
	o := mustPlace(t, b, 2, t0.Add(time.Hour))
	if err := b.Fill(pk, o.ID, "i-1"); err != nil {
		t.Fatal(err)
	}
	before := b.Running(pk)
	if err := b.Fill(pk, o.ID, "i-1"); !errors.Is(err, orderbook.ErrDuplicateFill) {
		t.Fatal(err)
	}
	if b.Running(pk) != before {
		t.Fatalf("running changed on duplicate fill: %d → %d", before, b.Running(pk))
	}
	audit(t, b)
}

// B3: Place returns a copy; mutating it must not affect the book.
func TestPlacedOrderIsACopy(t *testing.T) {
	b, _ := newBook()
	b.SetTarget(pk, 5)
	o := mustPlace(t, b, 5, t0.Add(time.Hour))
	o.Quantity = 600 // the incident's "desired knob" — must be inert
	o.State = orderbook.StateCancelled
	if got := b.Outstanding(pk); got != 5 {
		t.Fatalf("outstanding = %d after mutating returned copy, want 5 (B3)", got)
	}
	audit(t, b)
}

// B6: read-only accessors on unknown pools must not allocate state.
func TestReadAccessorsDoNotAllocatePools(t *testing.T) {
	b, _ := newBook()
	probe := core.PoolKey{Cell: "ghost", Tier: core.Tier2x, Arch: core.ArchAMD64, Lane: core.LaneOnDemand}
	_ = b.Target(probe)
	_ = b.Running(probe)
	_ = b.Outstanding(probe)
	_ = b.Gap(probe)
	_ = b.Tick(probe)
	_ = b.OpenOrders(probe)
	if n := len(b.Pools()); n != 0 {
		t.Fatalf("read probes allocated %d pools, want 0 (soak_week leak)", n)
	}
}
