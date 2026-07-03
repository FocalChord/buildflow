package placer_test

import (
	"errors"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/oracle"
	"github.com/buildflow-dev/buildflow/internal/placer"
)

var (
	t0     = time.Date(2026, 3, 2, 8, 55, 0, 0, time.UTC)
	pk     = core.PoolKey{Cell: "cell-a", Tier: core.Tier4x, Arch: core.ArchARM64, Lane: core.LaneOnDemand}
	spotPK = core.PoolKey{Cell: "cell-a", Tier: core.Tier4x, Arch: core.ArchARM64, Lane: core.LaneSpot}
)

// fakePred implements oracle.Predictor with a fixed, per-key estimate table
// so placer tests get deterministic durations without training an oracle.
// Its PredictRemaining and PassRate mirror oracle.DurationOracle's logic
// exactly, since the placer's drain selection depends on that behavior.
type fakePred struct{ est map[string]oracle.Estimate }

func (f fakePred) Predict(key string, tier core.Tier) oracle.Estimate {
	if e, ok := f.est[key]; ok {
		return e
	}
	return oracle.Estimate{P50: 10 * time.Minute, P90: 40 * time.Minute}
}

func (f fakePred) PredictRemaining(key string, tier core.Tier, elapsed time.Duration) time.Duration {
	e := f.Predict(key, tier)
	if rem := e.P50 - elapsed; rem > 0 {
		return rem
	}
	if rem := e.P90 - elapsed; rem > 0 {
		return rem
	}
	tail := (e.P90 - e.P50) / 2
	if tail < time.Minute {
		tail = time.Minute
	}
	return tail
}

func (f fakePred) PassRate(string) float64 { return 0.9 }

// onlyTenant is a GateKeeper that admits exactly one tenant, for QoS-gate
// tests.
type onlyTenant core.TenantID

func (o onlyTenant) Admit(t core.TenantID) bool { return t == core.TenantID(o) }

func newPlacer(pred oracle.Predictor, gate placer.GateKeeper, effective func(core.Contract) core.Contract) (*placer.Placer, *clock.Virtual) {
	clk := clock.NewVirtual(t0)
	return placer.New(clk, pred, gate, effective), clk
}

func mkStep(id, repo, name string, tier core.Tier, class core.QoSClass, contract core.Contract, tenant core.TenantID) core.Step {
	return core.Step{
		ID:       core.StepID(id),
		Tenant:   tenant,
		Repo:     repo,
		Name:     name,
		Tier:     tier,
		Class:    class,
		Contract: contract,
	}
}

// TestAssignBasicOrdersByEnqueueTime checks the basic claim path: a host
// with fewer slots than pending steps assigns the oldest-enqueued steps
// first and leaves the rest pending.
func TestAssignBasicOrdersByEnqueueTime(t *testing.T) {
	pl, clk := newPlacer(fakePred{}, nil, nil)
	pl.AddHost(pk, "h1", 2)

	s1 := mkStep("s1", "r1", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, s1); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	s2 := mkStep("s2", "r2", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, s2); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	s3 := mkStep("s3", "r3", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, s3); err != nil {
		t.Fatal(err)
	}

	got := pl.Assign(pk)
	if len(got) != 2 {
		t.Fatalf("assigned %d, want 2", len(got))
	}
	if got[0].Step.ID != "s1" || got[0].Host != "h1" {
		t.Fatalf("assignment 0 = %+v, want s1 on h1", got[0])
	}
	if got[1].Step.ID != "s2" || got[1].Host != "h1" {
		t.Fatalf("assignment 1 = %+v, want s2 on h1", got[1])
	}
	if pl.Pending(pk) != 1 {
		t.Fatalf("Pending = %d, want 1 (s3 stays)", pl.Pending(pk))
	}
}

// TestAssignTieBreaksByStepID checks the deterministic (I6) tie-break: steps
// enqueued at the same instant, out of ID order, are still assigned in ID
// order.
func TestAssignTieBreaksByStepID(t *testing.T) {
	pl, _ := newPlacer(fakePred{}, nil, nil)
	pl.AddHost(pk, "h1", 2)

	for _, id := range []string{"s3", "s1", "s2"} {
		s := mkStep(id, "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
		if err := pl.Enqueue(pk, s); err != nil {
			t.Fatal(err)
		}
	}
	got := pl.Assign(pk)
	if len(got) != 2 || got[0].Step.ID != "s1" || got[1].Step.ID != "s2" {
		t.Fatalf("assignments = %+v, want [s1 s2] (ID tie-break)", got)
	}
}

// TestEnqueueLaneBackstop checks feature 7's structural exclusion: an
// effectively-PROTECTED step may never enter a spot pool, while a
// CHECKPOINTABLE step that degrades to RESTARTABLE (no checkpoint engine,
// §4.4) may.
func TestEnqueueLaneBackstop(t *testing.T) {
	pl, _ := newPlacer(fakePred{}, nil, contracts.Capabilities{}.Effective)

	protectedStep := mkStep("p1", "r", "deploy", core.Tier4x, core.ClassInteractive, core.PROTECTED, "t")
	if err := pl.Enqueue(spotPK, protectedStep); !errors.Is(err, placer.ErrLaneViolation) {
		t.Fatalf("PROTECTED into spot: err = %v, want ErrLaneViolation", err)
	}

	ckStep := mkStep("c1", "r", "build", core.Tier4x, core.ClassInteractive, core.CHECKPOINTABLE, "t")
	if err := pl.Enqueue(spotPK, ckStep); err != nil {
		t.Fatalf("CHECKPOINTABLE (degraded to RESTARTABLE) into spot: %v", err)
	}
}

// TestAssignInteractivePreemptsScheduledForSlot checks the class ordering
// (feature 10): interactive work always claims a warm slot ahead of
// scheduled work, regardless of enqueue order.
func TestAssignInteractivePreemptsScheduledForSlot(t *testing.T) {
	pl, _ := newPlacer(fakePred{}, nil, nil)
	pl.AddHost(pk, "h1", 1)

	sched := mkStep("sched", "r", "nightly", core.Tier4x, core.ClassScheduled, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, sched); err != nil {
		t.Fatal(err)
	}
	inter := mkStep("inter", "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, inter); err != nil {
		t.Fatal(err)
	}

	got := pl.Assign(pk)
	if len(got) != 1 || got[0].Step.ID != "inter" || got[0].Host != "h1" {
		t.Fatalf("assignments = %+v, want [inter on h1]", got)
	}
	if pl.Pending(pk) != 1 {
		t.Fatalf("Pending = %d, want 1 (scheduled step stays)", pl.Pending(pk))
	}
}

// TestAssignQoSGateAdmitsOnlyConfiguredTenant checks feature 10's fairness
// gate: under contention, a denied tenant's step stays queued even though it
// was enqueued first, while an admitted tenant's later step is placed.
func TestAssignQoSGateAdmitsOnlyConfiguredTenant(t *testing.T) {
	pl, clk := newPlacer(fakePred{}, onlyTenant("a"), nil)
	pl.AddHost(pk, "h1", 1)

	sb := mkStep("sb", "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "b")
	if err := pl.Enqueue(pk, sb); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	sa := mkStep("sa", "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "a")
	if err := pl.Enqueue(pk, sa); err != nil {
		t.Fatal(err)
	}

	got := pl.Assign(pk)
	if len(got) != 1 || got[0].Step.ID != "sa" {
		t.Fatalf("assignments = %+v, want [sa] (tenant a admitted despite later enqueue)", got)
	}
	if pl.Pending(pk) != 1 {
		t.Fatalf("Pending = %d, want 1 (tenant b denied)", pl.Pending(pk))
	}
}

// TestDeadlineShifter exercises feature 9: a scheduled step with a
// completion window is not eligible to start until deadline − predicted P90
// − DeadlineSafety, and before that instant it may only claim surplus
// capacity — never a slot interactive work is waiting on.
func TestDeadlineShifter(t *testing.T) {
	est := map[string]oracle.Estimate{"r#nightly": {P50: 10 * time.Minute, P90: time.Hour}}
	// eligibleAt = t0+8h - 1h - 10m = t0+6h50m.

	t.Run("interactive wins the only slot while scheduled is parked", func(t *testing.T) {
		pl, _ := newPlacer(fakePred{est: est}, nil, nil)
		pl.AddHost(pk, "h1", 1)

		sched := mkStep("sched", "r", "nightly", core.Tier4x, core.ClassScheduled, core.RESTARTABLE, "t")
		sched.Deadline = t0.Add(8 * time.Hour)
		if err := pl.Enqueue(pk, sched); err != nil {
			t.Fatal(err)
		}
		inter := mkStep("inter", "r2", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
		if err := pl.Enqueue(pk, inter); err != nil {
			t.Fatal(err)
		}

		got := pl.Assign(pk)
		if len(got) != 1 || got[0].Step.ID != "inter" {
			t.Fatalf("assignments = %+v, want [inter]", got)
		}
		if pl.Pending(pk) != 1 {
			t.Fatalf("Pending = %d, want 1 (scheduled parked)", pl.Pending(pk))
		}
	})

	t.Run("surplus capacity places not-yet-eligible scheduled work when no interactive waits", func(t *testing.T) {
		pl, _ := newPlacer(fakePred{est: est}, nil, nil)
		pl.AddHost(pk, "h1", 2)

		sched := mkStep("sched", "r", "nightly", core.Tier4x, core.ClassScheduled, core.RESTARTABLE, "t")
		sched.Deadline = t0.Add(8 * time.Hour)
		if err := pl.Enqueue(pk, sched); err != nil {
			t.Fatal(err)
		}

		got := pl.Assign(pk)
		if len(got) != 1 || got[0].Step.ID != "sched" {
			t.Fatalf("assignments = %+v, want [sched] (surplus placement, freeSlots > len(stay))", got)
		}
		if pl.Pending(pk) != 0 {
			t.Fatalf("Pending = %d, want 0", pl.Pending(pk))
		}
	})

	t.Run("parked scheduled work is placed once eligible and capacity frees", func(t *testing.T) {
		pl, clk := newPlacer(fakePred{est: est}, nil, nil)
		pl.AddHost(pk, "h1", 1)

		sched := mkStep("sched", "r", "nightly", core.Tier4x, core.ClassScheduled, core.RESTARTABLE, "t")
		sched.Deadline = t0.Add(8 * time.Hour)
		if err := pl.Enqueue(pk, sched); err != nil {
			t.Fatal(err)
		}
		inter := mkStep("inter", "r2", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
		if err := pl.Enqueue(pk, inter); err != nil {
			t.Fatal(err)
		}
		got := pl.Assign(pk)
		if len(got) != 1 || got[0].Step.ID != "inter" {
			t.Fatalf("first assign = %+v, want [inter]", got)
		}

		if _, _, ok := pl.StepFinished("h1", "inter"); !ok {
			t.Fatal("StepFinished(inter) not found")
		}
		clk.Advance(6*time.Hour + 51*time.Minute) // now > eligibleAt (t0+6h50m)
		got = pl.Assign(pk)
		if len(got) != 1 || got[0].Step.ID != "sched" {
			t.Fatalf("second assign = %+v, want [sched] now eligible", got)
		}
	})
}

// TestChooseHostCohortPacking checks F4's cohort packing: steps predicted to
// finish together are packed onto the same host, segregated from a host
// already committed to a different finish-time cohort.
func TestChooseHostCohortPacking(t *testing.T) {
	// start is chosen so a 2h-P50 step's predicted finish lands 5s before a
	// half-hour cohort-bucket boundary: this keeps the cohort-fit penalty for
	// a same-P50 follow-up step small enough that it still beats a
	// completely fresh host (whose score is exactly 0).
	start := time.Date(2026, 3, 2, 8, 59, 55, 0, time.UTC)
	clk := clock.NewVirtual(start)
	pred := fakePred{est: map[string]oracle.Estimate{
		"repoA#build": {P50: 2 * time.Hour, P90: 3 * time.Hour},
		"repoB#build": {P50: 2 * time.Hour, P90: 3 * time.Hour},
		// repoC uses the fallback estimate (P50 10m, P90 40m).
	}}
	pl := placer.New(clk, pred, nil, nil)
	pl.AddHost(pk, "h1", 4)
	pl.AddHost(pk, "h2", 4)

	stepA := mkStep("a", "repoA", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, stepA); err != nil {
		t.Fatal(err)
	}
	got := pl.Assign(pk)
	if len(got) != 1 || got[0].Host != "h1" {
		t.Fatalf("step A landed on %+v, want h1 (empty-host tie-break)", got)
	}

	stepB := mkStep("b", "repoB", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, stepB); err != nil {
		t.Fatal(err)
	}
	got = pl.Assign(pk)
	if len(got) != 1 || got[0].Host != "h1" {
		t.Fatalf("step B (same 2h cohort) landed on %+v, want h1 (cohort fit)", got)
	}

	stepC := mkStep("c", "repoC", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, stepC); err != nil {
		t.Fatal(err)
	}
	got = pl.Assign(pk)
	if len(got) != 1 || got[0].Host != "h2" {
		t.Fatalf("step C (10m, different cohort) landed on %+v, want h2 (segregated from the 2h cohort)", got)
	}
}

// TestChooseHostCacheAffinityDominates checks F7: a host that recently ran a
// repo scores an order-of-magnitude bonus for the same repo's next step,
// dominating cohort-fit and packing terms.
func TestChooseHostCacheAffinityDominates(t *testing.T) {
	pl, clk := newPlacer(fakePred{}, nil, nil)
	pl.AddHost(pk, "h1", 2)
	pl.AddHost(pk, "h2", 2)

	stepX := mkStep("x", "repoR", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, stepX); err != nil {
		t.Fatal(err)
	}
	got := pl.Assign(pk)
	if len(got) != 1 || got[0].Host != "h1" {
		t.Fatalf("step X landed on %+v, want h1 (empty-host tie-break)", got)
	}
	if _, _, ok := pl.StepFinished("h1", "x"); !ok {
		t.Fatal("StepFinished(x) not found")
	}
	clk.Advance(time.Minute) // well inside the 30m affinity window

	stepY := mkStep("y", "repoR", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, stepY); err != nil {
		t.Fatal(err)
	}
	got = pl.Assign(pk)
	if len(got) != 1 || got[0].Host != "h1" {
		t.Fatalf("step Y (same repo, cache-warm) landed on %+v, want h1 (affinity dominates)", got)
	}
}

// TestSelectDrainOrdersByResidualWork checks F4's drain selection: hosts are
// ordered by predicted residual work, never age or a raw step count — an
// empty host drains before one with a nearly-finished step, which drains
// before one that just started a long step.
func TestSelectDrainOrdersByResidualWork(t *testing.T) {
	pred := fakePred{est: map[string]oracle.Estimate{
		"r1#build": {P50: 10 * time.Minute, P90: 40 * time.Minute},
		"r2#build": {P50: 2 * time.Hour, P90: 8 * time.Hour},
	}}
	pl, clk := newPlacer(pred, nil, nil)
	pl.AddHost(pk, "h1", 1)
	pl.AddHost(pk, "h2", 1)
	pl.AddHost(pk, "h3", 1)

	s1 := mkStep("s1", "r1", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, s1); err != nil {
		t.Fatal(err)
	}
	got := pl.Assign(pk)
	if len(got) != 1 || got[0].Host != "h1" {
		t.Fatalf("s1 landed on %+v, want h1", got)
	}

	clk.Advance(5 * time.Minute)

	s2 := mkStep("s2", "r2", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, s2); err != nil {
		t.Fatal(err)
	}
	got = pl.Assign(pk)
	if len(got) != 1 || got[0].Host != "h2" {
		t.Fatalf("s2 landed on %+v, want h2", got)
	}

	// h1: P50 10m, started 5m ago -> 5m residual. h2: fresh 2h step -> 2h
	// residual. h3: empty -> 0 residual.
	order := pl.SelectDrain(pk, 2)
	want := []core.HostID{"h3", "h1"}
	if len(order) != 2 || order[0] != want[0] || order[1] != want[1] {
		t.Fatalf("SelectDrain = %v, want %v", order, want)
	}
}

// TestSetDrainingStopsNewClaimsUntilEmpty checks the taint-and-wait
// guarantee (N2, kept verbatim): a draining host accepts no new claims, and
// DrainedEmpty only reports it once its running steps finish.
func TestSetDrainingStopsNewClaimsUntilEmpty(t *testing.T) {
	pl, _ := newPlacer(fakePred{}, nil, nil)
	pl.AddHost(pk, "h1", 2)

	running := mkStep("running", "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, running); err != nil {
		t.Fatal(err)
	}
	if got := pl.Assign(pk); len(got) != 1 {
		t.Fatalf("setup assign = %+v, want 1 assignment", got)
	}

	pl.SetDraining(pk, "h1", true)
	if got := pl.DrainedEmpty(pk); len(got) != 0 {
		t.Fatalf("DrainedEmpty = %v, want none (host still runs a step)", got)
	}

	newcomer := mkStep("newcomer", "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, newcomer); err != nil {
		t.Fatal(err)
	}
	got := pl.Assign(pk)
	if len(got) != 0 {
		t.Fatalf("assign onto draining host = %+v, want none", got)
	}
	if pl.Pending(pk) != 1 {
		t.Fatalf("Pending = %d, want 1 (draining host takes no new claims)", pl.Pending(pk))
	}

	if _, _, ok := pl.StepFinished("h1", "running"); !ok {
		t.Fatal("StepFinished(running) not found")
	}
	drained := pl.DrainedEmpty(pk)
	if len(drained) != 1 || drained[0] != "h1" {
		t.Fatalf("DrainedEmpty = %v, want [h1]", drained)
	}
}

// TestSelectRotationOldestFirst checks F7's rotation cohort: only hosts
// older than maxAge are candidates, oldest first.
func TestSelectRotationOldestFirst(t *testing.T) {
	pl, clk := newPlacer(fakePred{}, nil, nil)
	pl.AddHost(pk, "h1", 1)
	clk.Advance(time.Hour)
	pl.AddHost(pk, "h2", 1)
	clk.Advance(73 * time.Hour) // h1 age = 74h, h2 age = 73h
	pl.AddHost(pk, "h3", 1)     // age = 0

	got := pl.SelectRotation(pk, 72*time.Hour)
	want := []core.HostID{"h1", "h2"}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("SelectRotation = %v, want %v", got, want)
	}
}

// TestRemoveHostReturnsSortedRunningSteps checks that RemoveHost hands back
// a deterministic (I6), requeue-ready list and that the host fully vanishes
// from the placement view.
func TestRemoveHostReturnsSortedRunningSteps(t *testing.T) {
	pl, _ := newPlacer(fakePred{}, nil, nil)
	pl.AddHost(pk, "h1", 3)

	for _, id := range []string{"s3", "s1", "s2"} {
		s := mkStep(id, "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
		if err := pl.Enqueue(pk, s); err != nil {
			t.Fatal(err)
		}
	}
	if got := pl.Assign(pk); len(got) != 3 {
		t.Fatalf("assign = %+v, want 3 placed", got)
	}

	removed := pl.RemoveHost(pk, "h1")
	if len(removed) != 3 || removed[0].ID != "s1" || removed[1].ID != "s2" || removed[2].ID != "s3" {
		t.Fatalf("RemoveHost = %+v, want [s1 s2 s3]", removed)
	}
	if got := pl.StepsOn("h1"); got != nil {
		t.Fatalf("StepsOn(h1) after removal = %v, want nil", got)
	}
	if pl.HostExists("h1") {
		t.Fatal("HostExists(h1) after removal, want false")
	}
}

// TestPlacementViewReflectsInFlightAssignment checks the placer's
// contracts.PlacementView contract: a step counts as on its host from the
// moment of assignment (closing the in-flight window N2 cares about), and
// unknown hosts read as absent, not empty.
func TestPlacementViewReflectsInFlightAssignment(t *testing.T) {
	pl, _ := newPlacer(fakePred{}, nil, nil)
	pl.AddHost(pk, "h1", 1)

	s := mkStep("s", "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, s); err != nil {
		t.Fatal(err)
	}
	if got := pl.Assign(pk); len(got) != 1 {
		t.Fatalf("assign = %+v, want 1", got)
	}

	if !pl.HostExists("h1") {
		t.Fatal("HostExists(h1) = false, want true")
	}
	on := pl.StepsOn("h1")
	if len(on) != 1 || on[0].ID != "s" {
		t.Fatalf("StepsOn(h1) = %+v, want [s] (in-flight counts immediately)", on)
	}

	if pl.StepsOn("ghost") != nil {
		t.Fatal("StepsOn(unknown host) must be nil")
	}
	if pl.HostExists("ghost") {
		t.Fatal("HostExists(unknown host) must be false")
	}
}

// TestOldestWaitIgnoresParkedWork checks that deadline-shifted work not yet
// eligible is excluded from both the SLO-error signal (OldestWait, N1) and
// the reactive inventory-sizing term (EligiblePending, F1).
func TestOldestWaitIgnoresParkedWork(t *testing.T) {
	pl, clk := newPlacer(fakePred{}, nil, nil)

	sched := mkStep("sched", "r", "nightly", core.Tier4x, core.ClassScheduled, core.RESTARTABLE, "t")
	sched.Deadline = t0.Add(10 * time.Hour) // eligibleAt = t0+10h-40m-10m = t0+9h10m
	if err := pl.Enqueue(pk, sched); err != nil {
		t.Fatal(err)
	}

	clk.Advance(3 * time.Hour) // still well before eligibility
	if got := pl.OldestWait(pk); got != 0 {
		t.Fatalf("OldestWait = %v, want 0 (parked step ignored)", got)
	}
	if got := pl.EligiblePending(pk); got != 0 {
		t.Fatalf("EligiblePending = %d, want 0", got)
	}

	inter := mkStep("inter", "r", "build", core.Tier4x, core.ClassInteractive, core.RESTARTABLE, "t")
	if err := pl.Enqueue(pk, inter); err != nil {
		t.Fatal(err)
	}
	clk.Advance(2 * time.Minute)

	if got := pl.OldestWait(pk); got != 2*time.Minute {
		t.Fatalf("OldestWait = %v, want 2m (only the eligible step counts)", got)
	}
	if got := pl.EligiblePending(pk); got != 1 {
		t.Fatalf("EligiblePending = %d, want 1", got)
	}
}
