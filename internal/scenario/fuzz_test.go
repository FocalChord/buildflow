package scenario_test

import (
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/scenario"
	"github.com/buildflow-dev/buildflow/internal/sim/simworkload"
)

// FuzzFaultStorm is the property-based fault storm of §4.8: randomized
// fault schedules (ICE windows, throttles, reclaim storms, phantom hosts,
// partial fills) against a fixed workload, checking the global invariants
// on every run. SLOs may burn under arbitrary weather; invariants may not.
func FuzzFaultStorm(f *testing.F) {
	f.Add(uint64(1), []byte{10, 40, 1, 20, 60, 2, 30, 128, 0})
	f.Add(uint64(7), []byte{0, 255, 3, 90, 10, 1})

	f.Fuzz(func(t *testing.T, seed uint64, faults []byte) {
		spec := &scenario.Spec{
			Name:     "fault-storm",
			Seed:     seed,
			Duration: config.Duration(2 * time.Hour),
			Config: config.Config{
				Version: 1,
				Cells:   []config.CellSpec{{Name: "cell-a", Weight: 1}},
				Classes: map[core.QoSClass]config.ClassPolicy{
					core.ClassInteractive: {SLOP95TimeToStart: config.Duration(2 * time.Minute), Posture: config.PostureBalanced},
				},
				Pools: []config.PoolSpec{
					{
						Tier: core.Tier1x, Arch: core.ArchARM64, Lane: core.LaneOnDemand, SlotsPerHost: 8,
						Fallback: []config.FallbackRung{
							{InstanceType: "m7g.2xlarge", Zone: "az-a"},
							{InstanceType: "m7g.2xlarge", Zone: "az-b"},
						},
					},
					{
						Tier: core.Tier1x, Arch: core.ArchARM64, Lane: core.LaneSpot, SlotsPerHost: 8,
						Fallback: []config.FallbackRung{
							{InstanceType: "m7g.2xlarge", Zone: "az-a"},
						},
					},
				},
				Tenancy: config.Tenancy{BurstCredits: 2000, RefillPerMinute: 500},
			},
		}
		spec.Workload.Waves = []simworkload.Wave{{
			At: config.Duration(20 * time.Minute), Over: config.Duration(15 * time.Minute), Steps: 150,
			Class:       core.ClassInteractive,
			ContractMix: map[string]float64{"RESTARTABLE": 0.8, "PROTECTED": 0.2},
			DurationP50: config.Duration(6 * time.Minute), DurationSigma: 0.5,
		}}
		// Decode the fault schedule from the fuzz bytes: triples of
		// (kind, at-minutes, arg).
		rungs := []string{"m7g.2xlarge", "m6g.2xlarge"}
		for i := 0; i+2 < len(faults); i += 3 {
			kind, atMin, arg := faults[i]%5, int(faults[i+1])%110, faults[i+2]
			from := config.Duration(time.Duration(atMin) * time.Minute)
			until := config.Duration(time.Duration(atMin+5+int(arg)%30) * time.Minute)
			switch kind {
			case 0:
				spec.Cloud.ICE = append(spec.Cloud.ICE, scenario.ICESpec{
					InstanceType: rungs[int(arg)%2], Zone: "*", From: from, Until: until,
				})
			case 1:
				spec.Cloud.Throttle = append(spec.Cloud.Throttle, scenario.ThrottleSpec{From: from, Until: until})
			case 2:
				spec.Cloud.Reclaims = append(spec.Cloud.Reclaims, scenario.ReclaimSpec{
					At: from, Fraction: float64(arg%100) / 100,
				})
			case 3:
				spec.Cloud.PhantomRate = float64(arg%50) / 100
			case 4:
				spec.Cloud.MaxFillPerOrder = int(arg)%8 + 1
			}
		}
		// No SLO or throughput assertions: arbitrary weather may burn SLOs
		// (design §7: forecast misses cost latency). The global invariants
		// are checked by the runner on EVERY fuzz seed — including I6 via
		// the double-run inside RunTwice (goal §5).
		spec.Assert = scenario.Assertions{MaxPendingAtEnd: 1 << 30}

		res, err := scenario.RunTwice(spec)
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		for _, v := range res.Violations {
			t.Errorf("invariant violated under fault storm (seed %d): %s", seed, v)
		}
	})
}
