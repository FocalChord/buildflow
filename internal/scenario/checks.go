package scenario

// Named scenario-specific assertions beyond the global invariants — each of
// goal §5's named worlds registers its sharp edge here. A check receives
// the finished run and returns an error to fail it.

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
	"github.com/buildflow-dev/buildflow/internal/sim/simcell"
)

var customChecks = map[string]func(*Spec, *Result) error{
	"no_ghost_asks":         checkNoGhostAsks,
	"no_lull_liquidation":   checkNoLullLiquidation,
	"bounded_8x_wait":       checkBounded8xWait,
	"requeue_within_budget": checkRequeueBudget,
	"no_kills":              checkNoKills,
	"shortage_legibility":   checkShortageLegibility,
	"rotation_cohorts":      checkRotationCohorts,
	"failover_no_cliff":     checkFailoverNoCliff,
	"bounded_state":         checkBoundedState,
	"protected_never_spot":  checkProtectedNeverSpot,
}

// checkNoGhostAsks (ice_windup, region_shortage_degrade): at end of run no
// open order has outlived its deadline — stalled asks died on time, and the
// book holds no state a human would have to reset.
func checkNoGhostAsks(spec *Spec, res *Result) error {
	end := Anchor.Add(spec.Duration.Std())
	for _, k := range res.Brain.PoolKeys() {
		for _, o := range res.Brain.Book().OpenOrders(k) {
			if o.Deadline.Before(end) {
				return fmt.Errorf("order %s still open past its deadline %s — ghost ask", o.ID, o.Deadline)
			}
		}
	}
	return nil
}

// checkNoLullLiquidation (thrash_lull): zero Buildflow terminations inside
// the declared quiet windows — a 12-minute lull must not liquidate warm
// capacity the next wave repurchases (N3, Appendix A soft-delete obituary).
func checkNoLullLiquidation(spec *Spec, res *Result) error {
	for _, qw := range spec.Assert.QuietWindows {
		from, until := Anchor.Add(qw.From.Std()), Anchor.Add(qw.Until.Std())
		for _, t := range res.Cloud.Terminations() {
			if !t.Before(from) && t.Before(until) {
				return fmt.Errorf("termination at %s inside lull [%s, %s]", t.Format("15:04:05"), qw.From.Std(), qw.Until.Std())
			}
		}
	}
	return nil
}

// checkBounded8xWait (large_tier_starvation): p95 wait of 8x steps stays
// bounded — big tiers can never starve silently behind aggregate math
// (feature 5: surge lanes; Appendix A scale_on_starve obituary).
func checkBounded8xWait(_ *Spec, res *Result) error {
	waits := waitsByTier(res, core.Tier8x)
	if len(waits) == 0 {
		return fmt.Errorf("no 8x steps started — starved outright")
	}
	if got := p95Durations(waits); got > 5*time.Minute {
		return fmt.Errorf("8x p95 wait %s exceeds 5m", got)
	}
	return nil
}

// checkRequeueBudget (spot_reclaim_storm): no step is requeued beyond the
// budget, and every requeued step reaches a terminal state (feature 7:
// strict retry budgets).
func checkRequeueBudget(_ *Spec, res *Result) error {
	requeues := map[string]int{}
	final := map[string]string{}
	for _, r := range res.Records {
		if r.Kind != recorder.KindStepState {
			continue
		}
		var p struct {
			Step  string `json:"step"`
			State string `json:"state"`
		}
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			continue
		}
		if p.State == "requeued" {
			requeues[p.Step]++
		}
		final[p.Step] = p.State
	}
	for step, n := range requeues {
		if n > 2 { // controller.MaxRequeues
			return fmt.Errorf("step %s requeued %d times, budget is 2", step, n)
		}
		switch final[step] {
		case "finished", "failed", "started":
		default:
			return fmt.Errorf("requeued step %s ended in state %q — limbo", step, final[step])
		}
	}
	if len(requeues) == 0 {
		return fmt.Errorf("no requeues recorded — the storm did not exercise the budget path")
	}
	return nil
}

// checkNoKills (brain_kill_midwave): nothing died, period. Cells held
// position, running steps were unharmed (N2 static stability, I5).
func checkNoKills(_ *Spec, res *Result) error {
	for _, c := range cellsSorted(res.Cells) {
		if kills := c.Killed(); len(kills) > 0 {
			return fmt.Errorf("%d sandboxes killed (first: %s by %s) — brain death must harm nothing",
				len(kills), kills[0].Step.ID, kills[0].Cause)
		}
	}
	return nil
}

// checkShortageLegibility (region_shortage_degrade): the degradation is
// legible — provider failures are attributed in the ledger (order.failed
// and breaker records exist), and the shortage ends with zero ghost asks.
func checkShortageLegibility(spec *Spec, res *Result) error {
	failed, breakers := 0, 0
	for _, r := range res.Records {
		switch r.Kind {
		case recorder.KindOrderFailed:
			failed++
		case recorder.KindBreaker:
			breakers++
		}
	}
	if failed == 0 {
		return fmt.Errorf("no order.failed records — shortage was not attributed in the ledger (N5)")
	}
	if breakers == 0 {
		return fmt.Errorf("no breaker records — exhausted fallback chains must be legible (N4/N5)")
	}
	return checkNoGhostAsks(spec, res)
}

// checkRotationCohorts (cache_torch): rotation happened, cohort-scheduled —
// never more than a bucket's worth of rotations in any minute (F7: a
// synchronized purge is a warmth tax).
func checkRotationCohorts(_ *Spec, res *Result) error {
	var rotations []time.Time
	for _, r := range res.Records {
		if r.Kind != recorder.KindDrainDecision {
			continue
		}
		var p struct {
			Why string `json:"why"`
		}
		if err := json.Unmarshal(r.Payload, &p); err == nil && p.Why == "rotation" {
			rotations = append(rotations, r.TS)
		}
	}
	if len(rotations) == 0 {
		return fmt.Errorf("no rotation drains recorded — max_host_age was not enforced")
	}
	lo := 0
	for hi := range rotations {
		for rotations[hi].Sub(rotations[lo]) > time.Minute {
			lo++
		}
		if hi-lo+1 > 20 {
			return fmt.Errorf("%d rotations within one minute — synchronized purge", hi-lo+1)
		}
	}
	return nil
}

// checkFailoverNoCliff (cell_failover): cell B actually took the traffic,
// and the source cell wound down without a termination cliff.
func checkFailoverNoCliff(_ *Spec, res *Result) error {
	served := map[string]int{}
	for _, r := range res.Records {
		if r.Kind != recorder.KindSLOSample {
			continue
		}
		var p struct {
			Pool core.PoolKey `json:"pool"`
		}
		if err := json.Unmarshal(r.Payload, &p); err == nil {
			served[string(p.Pool.Cell)]++
		}
	}
	if served["cell-b"] == 0 {
		return fmt.Errorf("cell-b served nothing after the failover shift")
	}
	terms := res.Cloud.Terminations()
	lo := 0
	for hi := range terms {
		for terms[hi].Sub(terms[lo]) > time.Minute {
			lo++
		}
		if hi-lo+1 > 15 {
			return fmt.Errorf("%d terminations within one minute — drain cliff in the source cell", hi-lo+1)
		}
	}
	return nil
}

// checkBoundedState (soak_week): after seven days nothing leaks — no
// orphaned step tracking, no unredeemed tickets, no pending queue residue.
func checkBoundedState(_ *Spec, res *Result) error {
	if n := res.Brain.OpenSteps(); n != 0 {
		return fmt.Errorf("%d steps still tracked at end of soak — state leak", n)
	}
	if n := res.Brain.Guard().Outstanding(); n != 0 {
		return fmt.Errorf("%d unredeemed guard tickets at end of soak", n)
	}
	if res.Report.PendingSteps != 0 {
		return fmt.Errorf("%d steps pending at end of soak", res.Report.PendingSteps)
	}
	return nil
}

// checkProtectedNeverSpot (spot_reclaim_storm and friends): no PROTECTED
// step was ever killed by reclaim or preemption (belt over the I1 braces;
// also proves lane routing, F5).
func checkProtectedNeverSpot(_ *Spec, res *Result) error {
	for _, c := range cellsSorted(res.Cells) {
		for _, k := range c.Killed() {
			if k.Step.Contract == core.PROTECTED && k.Cause != simcell.KillLost {
				return fmt.Errorf("PROTECTED step %s killed by %s", k.Step.ID, k.Cause)
			}
		}
	}
	return nil
}

func waitsByTier(res *Result, tier core.Tier) []time.Duration {
	var out []time.Duration
	for _, r := range res.Records {
		if r.Kind != recorder.KindSLOSample {
			continue
		}
		var p struct {
			Pool   core.PoolKey `json:"pool"`
			WaitMS int64        `json:"wait_ms"`
		}
		if err := json.Unmarshal(r.Payload, &p); err == nil && p.Pool.Tier == tier {
			out = append(out, time.Duration(p.WaitMS)*time.Millisecond)
		}
	}
	return out
}

func p95Durations(ds []time.Duration) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(ds))
	copy(sorted, ds)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := (95*len(sorted)+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}
