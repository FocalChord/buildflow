package contracts_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

var t0 = time.Date(2026, 3, 2, 8, 55, 0, 0, time.UTC)

// fakeView is a mutable placement view: tests move steps around between
// authorization and redemption to prove re-validation.
type fakeView struct {
	hosts map[core.HostID][]core.Step
}

func newView() *fakeView { return &fakeView{hosts: map[core.HostID][]core.Step{}} }

func (v *fakeView) StepsOn(h core.HostID) []core.Step { return v.hosts[h] }
func (v *fakeView) HostExists(h core.HostID) bool     { _, ok := v.hosts[h]; return ok }
func (v *fakeView) addHost(h core.HostID)             { v.hosts[h] = nil }
func (v *fakeView) place(h core.HostID, s core.Step)  { v.hosts[h] = append(v.hosts[h], s) }

type fakeBudget map[core.StepID]int

func (b fakeBudget) RemainingRequeues(s core.StepID) int { return b[s] }

func step(id string, c core.Contract) core.Step {
	return core.Step{ID: core.StepID(id), Contract: c, Tier: core.Tier1x}
}

func newGuard(v *fakeView, b fakeBudget) (*contracts.Guard, *clock.Virtual, *recorder.Stream, *bytes.Buffer) {
	clk := clock.NewVirtual(t0)
	var buf bytes.Buffer
	rec := recorder.NewStream(clk, &buf)
	g := contracts.NewGuard(clk, v, b, rec, contracts.Capabilities{Checkpoint: false})
	return g, clk, rec, &buf
}

func TestTerminateEmptyHostAuthorizedAndRedeemed(t *testing.T) {
	v := newView()
	v.addHost("h1")
	g, _, _, _ := newGuard(v, fakeBudget{})

	tk, err := g.AuthorizeHostTermination("h1")
	if err != nil {
		t.Fatalf("authorize: %v", err)
	}
	r, err := g.Redeem(tk)
	if err != nil {
		t.Fatalf("redeem: %v", err)
	}
	if !r.Covers(contracts.TerminateHost, "h1") {
		t.Fatal("receipt must cover terminate-host h1")
	}
	if r.Covers(contracts.TerminateHost, "h2") || r.Covers(contracts.PreemptStep, "h1") {
		t.Fatal("receipt covers operations it must not")
	}
}

func TestTerminationDeniedWhileAnyStepRuns(t *testing.T) {
	for _, c := range []core.Contract{contracts.PROTECTED, contracts.RESTARTABLE, contracts.CHECKPOINTABLE} {
		v := newView()
		v.addHost("h1")
		v.place("h1", step("s1", c))
		g, _, _, _ := newGuard(v, fakeBudget{})
		_, err := g.AuthorizeHostTermination("h1")
		if err == nil {
			t.Fatalf("contract %v: termination of non-empty host must be denied (N2)", c)
		}
		if c == contracts.PROTECTED && !errors.Is(err, contracts.ErrProtected) {
			t.Fatalf("contract PROTECTED: err = %v, want ErrProtected", err)
		}
	}
}

func TestTerminationDeniedForUnknownHost(t *testing.T) {
	g, _, _, _ := newGuard(newView(), fakeBudget{})
	if _, err := g.AuthorizeHostTermination("ghost"); !errors.Is(err, contracts.ErrUnknownHost) {
		t.Fatalf("err = %v, want ErrUnknownHost", err)
	}
}

func TestRedeemRevalidatesPlacement(t *testing.T) {
	// A step lands on the host between authorization and redemption: the
	// fresher truth must win (N2).
	v := newView()
	v.addHost("h1")
	g, _, _, _ := newGuard(v, fakeBudget{})
	tk, err := g.AuthorizeHostTermination("h1")
	if err != nil {
		t.Fatal(err)
	}
	v.place("h1", step("late", contracts.PROTECTED))
	if _, err := g.Redeem(tk); !errors.Is(err, contracts.ErrHostNotEmpty) {
		t.Fatalf("redeem after late placement: err = %v, want ErrHostNotEmpty", err)
	}
}

func TestTicketSingleUse(t *testing.T) {
	v := newView()
	v.addHost("h1")
	g, _, _, _ := newGuard(v, fakeBudget{})
	tk, _ := g.AuthorizeHostTermination("h1")
	if _, err := g.Redeem(tk); err != nil {
		t.Fatalf("first redeem: %v", err)
	}
	if _, err := g.Redeem(tk); !errors.Is(err, contracts.ErrTicketInvalid) {
		t.Fatalf("second redeem: err = %v, want ErrTicketInvalid", err)
	}
}

func TestTicketExpires(t *testing.T) {
	v := newView()
	v.addHost("h1")
	g, clk, _, _ := newGuard(v, fakeBudget{})
	tk, _ := g.AuthorizeHostTermination("h1")
	clk.Advance(contracts.TicketTTL + time.Second)
	if _, err := g.Redeem(tk); !errors.Is(err, contracts.ErrTicketInvalid) {
		t.Fatalf("expired redeem: err = %v, want ErrTicketInvalid", err)
	}
}

func TestForgedTicketsRejected(t *testing.T) {
	v := newView()
	v.addHost("h1")
	g, _, _, _ := newGuard(v, fakeBudget{})

	if _, err := g.Redeem(nil); !errors.Is(err, contracts.ErrTicketInvalid) {
		t.Fatalf("nil ticket: %v", err)
	}
	if _, err := g.Redeem(&contracts.Ticket{}); !errors.Is(err, contracts.ErrTicketInvalid) {
		t.Fatalf("zero-value ticket: %v", err)
	}
	// A ticket from a different guard instance is a forgery here.
	g2, _, _, _ := newGuard(v, fakeBudget{})
	foreign, _ := g2.AuthorizeHostTermination("h1")
	if _, err := g.Redeem(foreign); !errors.Is(err, contracts.ErrTicketInvalid) {
		t.Fatalf("foreign ticket: %v", err)
	}
}

func TestZeroReceiptCoversNothing(t *testing.T) {
	var r contracts.Receipt
	if r.Covers(contracts.TerminateHost, "h1") {
		t.Fatal("zero-value receipt must cover nothing")
	}
	var nilr *contracts.Receipt
	if nilr.Covers(contracts.TerminateHost, "h1") {
		t.Fatal("nil receipt must cover nothing")
	}
	if err := contracts.Spend(nil, contracts.TerminateHost, "h1"); !errors.Is(err, contracts.ErrReceiptMismatch) {
		t.Fatalf("Spend(nil): %v", err)
	}
}

func TestPreemptionRespectsContractsAndBudget(t *testing.T) {
	v := newView()
	v.addHost("h1")
	pStep := step("p", contracts.PROTECTED)
	rStep := step("r", contracts.RESTARTABLE)
	ckStep := step("ck", contracts.CHECKPOINTABLE)
	spent := step("spent", contracts.RESTARTABLE)
	for _, s := range []core.Step{pStep, rStep, ckStep, spent} {
		v.place("h1", s)
	}
	budget := fakeBudget{"r": 2, "ck": 1, "spent": 0}
	g, _, _, _ := newGuard(v, budget)

	// PROTECTED: always denied, regardless of budget.
	if _, err := g.AuthorizePreemption("h1", pStep); !errors.Is(err, contracts.ErrProtected) {
		t.Fatalf("PROTECTED preemption: err = %v, want ErrProtected", err)
	}
	// RESTARTABLE with budget: allowed.
	tk, err := g.AuthorizePreemption("h1", rStep)
	if err != nil {
		t.Fatalf("RESTARTABLE preemption: %v", err)
	}
	r, err := g.Redeem(tk)
	if err != nil || !r.Covers(contracts.PreemptStep, "h1") || r.Step() != "r" {
		t.Fatalf("redeem: %v, receipt %+v", err, r)
	}
	// CHECKPOINTABLE degrades to RESTARTABLE without a checkpoint engine
	// (§4.4): preemption-with-requeue is allowed under budget.
	if _, err := g.AuthorizePreemption("h1", ckStep); err != nil {
		t.Fatalf("CHECKPOINTABLE degraded preemption: %v", err)
	}
	// Exhausted budget: denied.
	if _, err := g.AuthorizePreemption("h1", spent); !errors.Is(err, contracts.ErrBudgetExhausted) {
		t.Fatalf("exhausted budget: err = %v, want ErrBudgetExhausted", err)
	}
}

// A4: the guard must read the contract from the view, never trust the
// caller's copy, and refuse steps that are not placed on the named host.
func TestPreemptionUsesViewTruthNotCallerCopy(t *testing.T) {
	v := newView()
	v.addHost("h1")
	v.place("h1", step("s", contracts.PROTECTED)) // view truth: PROTECTED
	g, _, _, _ := newGuard(v, fakeBudget{"s": 5})

	staleCopy := step("s", contracts.RESTARTABLE) // attacker's stale copy
	if _, err := g.AuthorizePreemption("h1", staleCopy); !errors.Is(err, contracts.ErrProtected) {
		t.Fatalf("stale-copy mint: err = %v, want ErrProtected (view truth must win)", err)
	}
	if _, err := g.AuthorizePreemption("h1", step("ghost", contracts.RESTARTABLE)); !errors.Is(err, contracts.ErrStepNotPlaced) {
		t.Fatalf("unplaced step: err = %v, want ErrStepNotPlaced", err)
	}
	if _, err := g.AuthorizePreemption("nohost", staleCopy); !errors.Is(err, contracts.ErrUnknownHost) {
		t.Fatalf("unknown host: err = %v, want ErrUnknownHost", err)
	}
}

// A2: two planners cannot double-spend one budget unit — outstanding
// tickets reserve budget at mint.
func TestBudgetReservedByOutstandingTickets(t *testing.T) {
	v := newView()
	v.addHost("h1")
	s := step("s", contracts.RESTARTABLE)
	v.place("h1", s)
	g, _, _, _ := newGuard(v, fakeBudget{"s": 1})

	if _, err := g.AuthorizePreemption("h1", s); err != nil {
		t.Fatalf("first mint: %v", err)
	}
	if _, err := g.AuthorizePreemption("h1", s); !errors.Is(err, contracts.ErrBudgetExhausted) {
		t.Fatalf("second mint against reserved budget: err = %v, want ErrBudgetExhausted", err)
	}
}

// A2: redemption re-checks the live budget.
func TestRedeemRechecksBudget(t *testing.T) {
	v := newView()
	v.addHost("h1")
	s := step("s", contracts.RESTARTABLE)
	v.place("h1", s)
	budget := fakeBudget{"s": 1}
	g, _, _, _ := newGuard(v, budget)
	tk, err := g.AuthorizePreemption("h1", s)
	if err != nil {
		t.Fatal(err)
	}
	budget["s"] = 0 // budget spent elsewhere between mint and redeem
	if _, err := g.Redeem(tk); !errors.Is(err, contracts.ErrBudgetExhausted) {
		t.Fatalf("redeem with spent budget: err = %v, want ErrBudgetExhausted", err)
	}
}

// A3: redemption fails closed when the world stops answering.
func TestRedeemFailsClosedOnMissingInformation(t *testing.T) {
	// Host vanishes from the view between mint and redeem.
	v := newView()
	v.addHost("h1")
	g, _, _, _ := newGuard(v, fakeBudget{})
	tk, err := g.AuthorizeHostTermination("h1")
	if err != nil {
		t.Fatal(err)
	}
	delete(v.hosts, "h1")
	if _, err := g.Redeem(tk); !errors.Is(err, contracts.ErrUnknownHost) {
		t.Fatalf("redeem for vanished host: err = %v, want ErrUnknownHost (fail closed)", err)
	}

	// Step vanishes from the host between mint and redeem.
	v2 := newView()
	v2.addHost("h1")
	s := step("s", contracts.RESTARTABLE)
	v2.place("h1", s)
	g2, _, _, _ := newGuard(v2, fakeBudget{"s": 1})
	tk2, err := g2.AuthorizePreemption("h1", s)
	if err != nil {
		t.Fatal(err)
	}
	v2.hosts["h1"] = nil
	if _, err := g2.Redeem(tk2); !errors.Is(err, contracts.ErrStepNotPlaced) {
		t.Fatalf("redeem for vanished step: err = %v, want ErrStepNotPlaced (fail closed)", err)
	}
}

// A1: receipts are single-spend, short-lived, and copies share spend state.
func TestReceiptSingleSpendAndExpiry(t *testing.T) {
	v := newView()
	v.addHost("h1")
	g, clk, _, _ := newGuard(v, fakeBudget{})
	tk, _ := g.AuthorizeHostTermination("h1")
	r, err := g.Redeem(tk)
	if err != nil {
		t.Fatal(err)
	}
	rCopy := *r // copying must not fork the spend state
	if err := contracts.Spend(r, contracts.TerminateHost, "h1"); err != nil {
		t.Fatalf("first spend: %v", err)
	}
	if err := contracts.Spend(r, contracts.TerminateHost, "h1"); !errors.Is(err, contracts.ErrReceiptMismatch) {
		t.Fatalf("second spend: err = %v, want ErrReceiptMismatch (single-spend)", err)
	}
	if err := contracts.Spend(&rCopy, contracts.TerminateHost, "h1"); !errors.Is(err, contracts.ErrReceiptMismatch) {
		t.Fatalf("spend via copy after spend: err = %v, want ErrReceiptMismatch (A1)", err)
	}

	// Expiry: an unspent receipt dies after ReceiptTTL — the
	// retry-after-throttle world-change window is closed.
	tk2, _ := g.AuthorizeHostTermination("h1")
	r2, err := g.Redeem(tk2)
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(contracts.ReceiptTTL + time.Second)
	if err := contracts.Spend(r2, contracts.TerminateHost, "h1"); !errors.Is(err, contracts.ErrReceiptMismatch) {
		t.Fatalf("spend after ReceiptTTL: err = %v, want ErrReceiptMismatch (A1)", err)
	}
}

// A6: authorize-then-replan must not leak tickets or pin budget forever.
func TestExpiredTicketsSweptAndBudgetReleased(t *testing.T) {
	v := newView()
	v.addHost("h1")
	s := step("s", contracts.RESTARTABLE)
	v.place("h1", s)
	g, clk, _, _ := newGuard(v, fakeBudget{"s": 1})
	if _, err := g.AuthorizePreemption("h1", s); err != nil {
		t.Fatal(err)
	}
	if g.Outstanding() != 1 {
		t.Fatalf("outstanding = %d, want 1", g.Outstanding())
	}
	clk.Advance(contracts.TicketTTL + time.Second)
	if g.Outstanding() != 0 {
		t.Fatalf("outstanding = %d after TTL, want 0 (sweep)", g.Outstanding())
	}
	// The reservation is released: budget is mintable again.
	if _, err := g.AuthorizePreemption("h1", s); err != nil {
		t.Fatalf("mint after sweep: %v (reservation must be released)", err)
	}
}

// A5: contract values this build does not recognize are PROTECTED.
func TestUnknownContractFailsClosed(t *testing.T) {
	caps := contracts.Capabilities{}
	if got := caps.Effective(core.Contract(7)); got != contracts.PROTECTED {
		t.Fatalf("Effective(unknown) = %v, want PROTECTED (fail closed)", got)
	}
	v := newView()
	v.addHost("h1")
	weird := step("w", core.Contract(9))
	v.place("h1", weird)
	g, _, _, _ := newGuard(v, fakeBudget{"w": 5})
	if _, err := g.AuthorizePreemption("h1", weird); !errors.Is(err, contracts.ErrProtected) {
		t.Fatalf("unknown contract preemption: err = %v, want ErrProtected", err)
	}
}

func TestPreemptRedeemRevalidatesContract(t *testing.T) {
	// The step's contract is corrected to PROTECTED after authorization
	// (e.g., late inference update): redemption must refuse.
	v := newView()
	v.addHost("h1")
	g, _, _, _ := newGuard(v, fakeBudget{"s": 1})
	s := step("s", contracts.RESTARTABLE)
	v.place("h1", s)
	tk, err := g.AuthorizePreemption("h1", s)
	if err != nil {
		t.Fatal(err)
	}
	v.hosts["h1"] = []core.Step{step("s", contracts.PROTECTED)}
	if _, err := g.Redeem(tk); !errors.Is(err, contracts.ErrProtected) {
		t.Fatalf("redeem after contract change: err = %v, want ErrProtected", err)
	}
}

func TestDenialsAreFlightRecorded(t *testing.T) {
	v := newView()
	v.addHost("h1")
	v.place("h1", step("p", contracts.PROTECTED))
	g, _, rec, buf := newGuard(v, fakeBudget{})
	_, _ = g.AuthorizeHostTermination("h1")
	if err := rec.Flush(); err != nil {
		t.Fatal(err)
	}
	recs, err := recorder.NewReader(buf).All()
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Kind != recorder.KindGuardDenial {
		t.Fatalf("want one guard.denial record, got %+v", recs)
	}
}

func TestCapabilitiesEffective(t *testing.T) {
	noEngine := contracts.Capabilities{Checkpoint: false}
	engine := contracts.Capabilities{Checkpoint: true}
	if got := noEngine.Effective(contracts.CHECKPOINTABLE); got != contracts.RESTARTABLE {
		t.Fatalf("no engine: CHECKPOINTABLE effective = %v, want RESTARTABLE (§4.4 degradation)", got)
	}
	if got := engine.Effective(contracts.CHECKPOINTABLE); got != contracts.CHECKPOINTABLE {
		t.Fatalf("engine: CHECKPOINTABLE effective = %v, want CHECKPOINTABLE", got)
	}
	for _, caps := range []contracts.Capabilities{noEngine, engine} {
		if got := caps.Effective(contracts.PROTECTED); got != contracts.PROTECTED {
			t.Fatal("PROTECTED must never degrade")
		}
	}
}

func TestInfer(t *testing.T) {
	override := contracts.RESTARTABLE
	cases := []struct {
		name string
		meta contracts.StepMeta
		want core.Contract
	}{
		{"plain test step", contracts.StepMeta{Name: "unit tests"}, contracts.RESTARTABLE},
		{"deploy name", contracts.StepMeta{Name: "Deploy to prod"}, contracts.PROTECTED},
		{"release name", contracts.StepMeta{Name: "cut-release"}, contracts.PROTECTED},
		{"migration", contracts.StepMeta{Name: "db-migrate"}, contracts.PROTECTED},
		{"environment set", contracts.StepMeta{Name: "tests", Environment: "production"}, contracts.PROTECTED},
		{"oidc", contracts.StepMeta{Name: "tests", UsesOIDC: true}, contracts.PROTECTED},
		{"override wins", contracts.StepMeta{Name: "deploy", Override: &override}, contracts.RESTARTABLE},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := contracts.Infer(tc.meta); got != tc.want {
				t.Fatalf("Infer(%+v) = %v, want %v", tc.meta, got, tc.want)
			}
		})
	}
}

func TestZeroValueContractIsProtected(t *testing.T) {
	// An unclassified step must get the strongest guarantee (core.Contract
	// zero value), not the cheapest.
	var s core.Step
	if s.Contract != contracts.PROTECTED {
		t.Fatal("zero-value contract must be PROTECTED")
	}
}
