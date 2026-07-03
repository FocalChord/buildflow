package scenario_test

import (
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/scenario"
	"github.com/buildflow-dev/buildflow/internal/sim/simworkload"
)

// smokeSpec is a small Monday-morning-shaped world: a trough, then a wave.
func smokeSpec() *scenario.Spec {
	s := &scenario.Spec{
		Name:     "smoke",
		Seed:     42,
		Duration: config.Duration(3 * time.Hour),
		Config: config.Config{
			Version: 1,
			Cells:   []config.CellSpec{{Name: "cell-a", Weight: 1}},
			Classes: map[core.QoSClass]config.ClassPolicy{
				core.ClassInteractive: {SLOP95TimeToStart: config.Duration(2 * time.Minute), Posture: config.PostureAggressive},
				core.ClassScheduled:   {SLOP95TimeToStart: config.Duration(5 * time.Minute), Posture: config.PostureBalanced},
			},
			Pools: []config.PoolSpec{
				{
					Tier: core.Tier1x, Arch: core.ArchARM64, Lane: core.LaneOnDemand, SlotsPerHost: 8,
					Fallback: []config.FallbackRung{
						{InstanceType: "m7g.2xlarge", Zone: "az-a"},
						{InstanceType: "m7g.2xlarge", Zone: "az-b"},
					},
				},
			},
			Tenancy: config.Tenancy{BurstCredits: 5000, RefillPerMinute: 1000},
		},
	}
	s.Workload.Waves = []simworkload.Wave{
		{
			At: config.Duration(30 * time.Minute), Over: config.Duration(15 * time.Minute), Steps: 200,
			Class: core.ClassInteractive, DurationP50: config.Duration(6 * time.Minute), DurationSigma: 0.5,
			LookaheadLead: config.Duration(2 * time.Minute),
		},
	}
	s.Assert = scenario.Assertions{
		P95TimeToStart: map[core.QoSClass]config.Duration{
			core.ClassInteractive: config.Duration(2 * time.Minute),
		},
		MinStarted:      200,
		MaxPendingAtEnd: 0,
		AllSubmitted:    true,
	}
	return s
}

func TestSmokeScenarioPasses(t *testing.T) {
	res, err := scenario.RunTwice(smokeSpec())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if err := res.Failed(); err != nil {
		t.Fatalf("%v\nreport: %+v", err, res.Report)
	}
	if res.Report.TotalHostHours <= 0 {
		t.Fatal("cost proxy did not accrue")
	}
	t.Logf("smoke: events=%d wall=%s p95=%v hosts=%.1fh",
		res.Events, res.WallTime, res.Report.P95TimeToStart, res.Report.TotalHostHours)
}

// TestSmokeDeterminism runs the same seed twice more explicitly and a
// different seed, pinning I6 at the scenario level.
func TestSmokeDeterminism(t *testing.T) {
	a, err := scenario.Run(smokeSpec())
	if err != nil {
		t.Fatal(err)
	}
	b, err := scenario.Run(smokeSpec())
	if err != nil {
		t.Fatal(err)
	}
	if a.Hash != b.Hash {
		t.Fatalf("I6: same seed, different hashes: %s vs %s", a.Hash, b.Hash)
	}
	spec := smokeSpec()
	spec.Seed = 43
	c, err := scenario.Run(spec)
	if err != nil {
		t.Fatal(err)
	}
	if a.Hash == c.Hash {
		t.Fatal("different seeds produced identical recorder bytes: seed not wired")
	}
}
