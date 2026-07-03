package inventory_test

import (
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/inventory"
)

var (
	t0 = time.Date(2026, 3, 2, 8, 55, 0, 0, time.UTC)
	pk = core.PoolKey{Cell: "cell-a", Tier: core.Tier4x, Arch: core.ArchARM64, Lane: core.LaneOnDemand}

	// balancedTuning matches inventory.DefaultTuning's balanced posture,
	// spelled out explicitly so the test documents the numbers it depends on.
	balancedTuning = inventory.Tuning{
		Fractile:          0.80,
		HysteresisBand:    0.10,
		ShrinkHold:        10 * time.Minute,
		MaxShrinkFraction: 0.20,
		LeadTimePrior:     90 * time.Second,
	}
)

func newMgr() (*inventory.Manager, *clock.Virtual) {
	clk := clock.NewVirtual(t0)
	return inventory.New(clk), clk
}

// TestTargetNewsvendorFractile checks the newsvendor core (F3): Q* = μ +
// z(q)·σ slots, converted to hosts by ceil-dividing slotsPerHost. z(0.8) ≈
// 0.8416212335729143, so 100 + 0.8416212335729143·10 = 108.4162..., /4 =
// 27.104..., which ceils to 28 hosts.
func TestTargetNewsvendorFractile(t *testing.T) {
	m, _ := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.Target(pk, inventory.Demand{Mean: 100, Std: 10}, 4); got != 28 {
		t.Fatalf("Target = %d, want 28 (newsvendor: 100+z(0.8)*10=108.416, /4=27.104, ceil=28)", got)
	}
}

// TestTargetPendingNow checks the F1 reactive correction: pending steps add
// directly to the stock target as forecast error made visible.
func TestTargetPendingNow(t *testing.T) {
	m, _ := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.Target(pk, inventory.Demand{PendingNow: 9}, 4); got != 3 {
		t.Fatalf("Target = %d, want 3 (9 pending slots / 4 per host, ceil)", got)
	}
}

// TestTargetFastUp checks N3's asymmetry: a rising raw target is applied
// instantly, with no hold or hysteresis.
func TestTargetFastUp(t *testing.T) {
	m, _ := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.Target(pk, inventory.Demand{Mean: 40}, 4); got != 10 {
		t.Fatalf("initial target = %d, want 10", got)
	}
	if got := m.Target(pk, inventory.Demand{Mean: 400}, 4); got != 100 {
		t.Fatalf("target after demand spike = %d, want 100 (fast-up applies instantly)", got)
	}
}

// TestTargetHysteresisHold checks the thrash_lull defense: a raw target that
// dips but stays within HysteresisBand of the current target holds position.
func TestTargetHysteresisHold(t *testing.T) {
	m, _ := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.Target(pk, inventory.Demand{Mean: 100, Std: 10}, 4); got != 28 {
		t.Fatalf("target = %d, want 28", got)
	}
	// raw = ceil(104/4) = 26, and 26 >= 28*(1-0.1) = 25.2: inside the band.
	if got := m.Target(pk, inventory.Demand{Mean: 104}, 4); got != 28 {
		t.Fatalf("target after in-band dip = %d, want 28 (hysteresis hold)", got)
	}
}

// TestTargetShrinkDiscipline walks the full shrink sequence (N3): a dip below
// the band only arms the hold, ShrinkHold must fully elapse before any step
// down, each step is bounded by MaxShrinkFraction and re-arms the hold, and
// repeated hold periods eventually drain the target to zero.
func TestTargetShrinkDiscipline(t *testing.T) {
	m, clk := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.Target(pk, inventory.Demand{Mean: 100, Std: 10}, 4); got != 28 {
		t.Fatalf("target = %d, want 28", got)
	}

	// Demand drops to zero: the same tick only arms the hold.
	if got := m.Target(pk, inventory.Demand{}, 4); got != 28 {
		t.Fatalf("target immediately after drop = %d, want 28", got)
	}

	clk.Advance(9*time.Minute + 59*time.Second)
	if got := m.Target(pk, inventory.Demand{}, 4); got != 28 {
		t.Fatalf("target at 9m59s = %d, want 28 (ShrinkHold not yet elapsed)", got)
	}

	clk.Advance(2 * time.Second) // now 10m01s since belowSince
	if got := m.Target(pk, inventory.Demand{}, 4); got != 22 {
		t.Fatalf("target after ShrinkHold elapses = %d, want 22 (ceil(28*0.2)=6 step)", got)
	}

	// Re-armed hold: calling again immediately does not step further.
	if got := m.Target(pk, inventory.Demand{}, 4); got != 22 {
		t.Fatalf("target immediately after shrink = %d, want 22 (hold re-armed)", got)
	}

	// Repeated hold periods drain the target to zero, monotonically.
	prev := 22
	for i := 0; i < 40 && prev > 0; i++ {
		clk.Advance(10*time.Minute + time.Second)
		got := m.Target(pk, inventory.Demand{}, 4)
		if got > prev {
			t.Fatalf("target rose during shrink sequence: %d -> %d", prev, got)
		}
		prev = got
	}
	if prev != 0 {
		t.Fatalf("target did not reach 0, stuck at %d", prev)
	}
}

// TestTargetRiseResetsHold checks that a fast-up cancels haveBelow (N3): a
// subsequent dip must arm a fresh ShrinkHold rather than inherit an older
// belowSince, even though enough absolute time has passed that a stale timer
// would already have fired.
func TestTargetRiseResetsHold(t *testing.T) {
	m, clk := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.Target(pk, inventory.Demand{Mean: 100, Std: 10}, 4); got != 28 {
		t.Fatalf("target = %d, want 28", got)
	}

	// Dip below the band: arms the hold (belowSince = now).
	if got := m.Target(pk, inventory.Demand{Mean: 80}, 4); got != 28 { // raw=20
		t.Fatalf("target after dip = %d, want 28", got)
	}

	clk.Advance(11 * time.Minute) // long enough that a stale hold would now fire

	// A rise cancels haveBelow before any shrink can happen.
	if got := m.Target(pk, inventory.Demand{Mean: 112}, 4); got != 28 { // raw=28, fast-up
		t.Fatalf("target after rise = %d, want 28", got)
	}

	// Dipping again right away must not shrink: the hold was reset by the
	// rise, not inherited from the dip 11 minutes ago.
	if got := m.Target(pk, inventory.Demand{Mean: 80}, 4); got != 28 {
		t.Fatalf("target right after rise+dip = %d, want 28 (fresh hold armed by the rise)", got)
	}

	clk.Advance(5 * time.Minute) // only 5m into the fresh hold
	if got := m.Target(pk, inventory.Demand{Mean: 80}, 4); got != 28 {
		t.Fatalf("target at 5m into fresh hold = %d, want 28", got)
	}

	clk.Advance(6 * time.Minute) // now 11m into the fresh hold: shrink fires
	if got := m.Target(pk, inventory.Demand{Mean: 80}, 4); got != 22 {
		t.Fatalf("target after fresh ShrinkHold elapses = %d, want 22", got)
	}
}

// TestTargetSurgeFloor checks feature 5's surge lane floor: the raw target
// never falls below SurgeFloorHosts, even with zero demand from the start.
func TestTargetSurgeFloor(t *testing.T) {
	m, _ := newMgr()
	tun := balancedTuning
	tun.SurgeFloorHosts = 2
	m.Configure(pk, tun)
	if got := m.Target(pk, inventory.Demand{}, 4); got != 2 {
		t.Fatalf("target with zero demand = %d, want 2 (surge floor)", got)
	}
}

// TestTargetSlotsPerHostFloor checks that a non-positive slotsPerHost is
// treated as 1, never as a divide-by-zero or negative-capacity host.
func TestTargetSlotsPerHostFloor(t *testing.T) {
	m, _ := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.Target(pk, inventory.Demand{Mean: 5}, 0); got != 5 {
		t.Fatalf("target = %d, want 5 (slotsPerHost<1 treated as 1)", got)
	}
}

// TestObserveLeadTime checks the acquisition-latency EWMA (alpha 0.2): it
// starts at LeadTimePrior and moves toward each observation.
func TestObserveLeadTime(t *testing.T) {
	m, _ := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.LeadTime(pk); got != 90*time.Second {
		t.Fatalf("initial lead time = %v, want 90s prior", got)
	}
	m.ObserveLeadTime(pk, 300*time.Second)
	want := 132 * time.Second // 0.2*300 + 0.8*90
	if got := m.LeadTime(pk); got != want {
		t.Fatalf("lead time after observe = %v, want %v", got, want)
	}
}

// TestDispose checks the surplus-host disposition ladder (Appendix A.2): a
// forecast-conditional hold, never a fixed timer.
func TestDispose(t *testing.T) {
	m, _ := newMgr()
	m.Configure(pk, balancedTuning)
	if got := m.Dispose(pk, 20, 10); got != inventory.HoldWarm {
		t.Fatalf("Dispose(next=20,warm=10) = %v, want HoldWarm", got)
	}
	if got := m.Dispose(pk, 6, 10); got != inventory.StopResume {
		t.Fatalf("Dispose(next=6,warm=10) = %v, want StopResume (10 < 12)", got)
	}
	if got := m.Dispose(pk, 4, 10); got != inventory.Terminate {
		t.Fatalf("Dispose(next=4,warm=10) = %v, want Terminate (10 >= 8)", got)
	}
}
