package main

import (
	"fmt"
	"io"
	"time"

	"github.com/spf13/cobra"

	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/scenario"
)

// demoWorlds are the headline scenarios the demo narrates, in order.
var demoWorlds = []struct {
	name  string
	story string
	after func(io.Writer, *scenario.Result)
}{
	{
		name: "monday_0855",
		story: `Monday 08:55 (design-doc §1): the fleet sits at its weekend trough. At
08:58 a mega-tenant's nightly crons fire; at 09:02 three time zones start
pushing code — 1,750 steps in minutes, sizes 1x to 8x, some of them
PROTECTED deploys. The forecaster has the cron calendar and webhook
lookahead, so capacity is warming before the wave lands.`,
		after: func(w io.Writer, r *scenario.Result) {
			p95 := r.Report.P95TimeToStart[core.ClassInteractive]
			_, _ = fmt.Fprintf(w, "  → p95 time-to-start %s against a 2m SLO, %.0f host-hours spent,\n", p95.Truncate(time.Millisecond), r.Report.TotalHostHours)
			_, _ = fmt.Fprintf(w, "    every step served, zero invariant violations.\n")
		},
	},
	{
		name: "ice_windup",
		story: `The production incident (design-doc §4.8): mid-burst, one AZ's instance
type hits zero capacity. The legacy scaler once wound its desired count to
600 against ~100 running instances; a human reset it by hand. Buildflow's
order book makes that windup structurally impossible — the ask can never
exceed the inventory gap, stalled orders die at their deadline, and the
fallback chain answers within the same decision.`,
		after: func(w io.Writer, r *scenario.Result) {
			p95 := r.Report.P95TimeToStart[core.ClassInteractive]
			_, _ = fmt.Fprintf(w, "  → capacity failed over to healthy rungs; p95 %s; no ghost asks,\n", p95.Truncate(time.Millisecond))
			_, _ = fmt.Fprintf(w, "    no windup, no thundering-herd recovery, no human reset.\n")
		},
	},
	{
		name: "brain_kill_midwave",
		story: `Kill the brain mid-wave (N2: never harm running work, even by dying).
The controller process is destroyed during a 600-step burst and restarted
five minutes later. Cells hold position; running builds keep running; the
new brain reconciles from the flight recorder plus the live world.`,
		after: func(w io.Writer, r *scenario.Result) {
			_, _ = fmt.Fprintf(w, "  → zero sandboxes killed, every acknowledged step eventually served,\n")
			_, _ = fmt.Fprintf(w, "    order book audit clean after recovery (I5).\n")
		},
	},
}

// newDemoCmd is `buildflow demo`: one command, one human-readable
// end-to-end story a stranger can run (goal §8.2). It executes real
// scenarios on the Wind Tunnel — nothing canned, every number computed in
// this run, deterministically.
func newDemoCmd() *cobra.Command {
	var dir string
	cmd := &cobra.Command{
		Use:   "demo",
		Short: "Run the end-to-end demo: three headline scenarios, narrated",
		RunE: func(cmd *cobra.Command, _ []string) error {
			out := cmd.OutOrStdout()
			_, _ = fmt.Fprintln(out, `
BUILDFLOW DEMO — a CI/CD-first autoscaler in its Wind Tunnel
============================================================
Buildflow scales CI fleets by forecasting demand from the CI control plane
(cron calendars, pipeline DAGs, webhooks) instead of reacting to cluster
state. Below, the real controller — demand ledger, duration oracle, order
book, cohort placer, N2 termination guard — runs against a simulated cloud
on virtual time. Hours of fleet time execute in seconds; every run is
seeded and reproducible (same seed ⇒ byte-identical decision ledger).`)

			for i, world := range demoWorlds {
				spec, err := loadOne(dir, world.name)
				if err != nil {
					return err
				}
				_, _ = fmt.Fprintf(out, "\n[%d/%d] %s\n%s\n\n", i+1, len(demoWorlds), spec.Name, world.story)
				start := time.Now()
				res, err := scenario.RunTwice(spec)
				if err != nil {
					return err
				}
				if err := res.Failed(); err != nil {
					_, _ = fmt.Fprintf(out, "  RESULT: FAIL\n  %v\n", err)
					return err
				}
				_, _ = fmt.Fprintf(out, "  simulated %s of fleet time in %s wall clock (%d events, seed %d)\n",
					spec.Duration.Std(), time.Since(start).Truncate(time.Millisecond), res.Events, spec.Seed)
				world.after(out, res)
				_, _ = fmt.Fprintf(out, "  determinism: double-run ledger hash %s… identical both runs (I6)\n", res.Hash[:16])
			}

			_, _ = fmt.Fprintln(out, `
============================================================
All three worlds green, invariants I1–I6 held on every tick:
  I1 no PROTECTED step harmed by any Buildflow action
  I2 order book truthful (ask ≤ gap, no duplicates, cancels shrink)
  I3 actuation churn bounded (no thundering herds)
  I4 SLO accounting consistent with the event log
  I5 controller death harms nothing
  I6 same seed ⇒ byte-identical run

Run the full 13-scenario suite yourself:   make scenarios
Explore a single world:                    ./bin/buildflow sim run --scenario ice_windup
Read why it's built this way:              design-doc.md`)
			return nil
		},
	}
	cmd.Flags().StringVar(&dir, "scenarios", "./scenarios", "scenario directory")
	return cmd
}

func loadOne(dir, name string) (*scenario.Spec, error) {
	specs, err := scenario.LoadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, s := range specs {
		if s.Name == name {
			return s, nil
		}
	}
	return nil, fmt.Errorf("demo scenario %q missing from %s", name, dir)
}
