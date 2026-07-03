package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	"github.com/buildflow-dev/buildflow/internal/scenario"
)

// newSimCmd wires the Wind Tunnel CLI: the scenario regression suite of
// goal §5, runnable by anyone, deterministically (feature 13).
func newSimCmd() *cobra.Command {
	sim := &cobra.Command{
		Use:   "sim",
		Short: "Run the Wind Tunnel deterministic simulator",
	}

	var (
		dir         string
		name        string
		all         bool
		checkDeterm bool
		reportPath  string
	)
	run := &cobra.Command{
		Use:   "run",
		Short: "Run scenarios with invariants I1-I6 checked",
		RunE: func(cmd *cobra.Command, _ []string) error {
			specs, err := scenario.LoadDir(dir)
			if err != nil {
				return err
			}
			if !all {
				var picked []*scenario.Spec
				for _, s := range specs {
					if s.Name == name {
						picked = append(picked, s)
					}
				}
				if len(picked) == 0 {
					return fmt.Errorf("scenario %q not found in %s (use --all for the suite)", name, dir)
				}
				specs = picked
			}
			out := cmd.OutOrStdout()
			failures := 0
			type row struct {
				Name       string            `json:"name"`
				Seed       uint64            `json:"seed"`
				Hash       string            `json:"hash"`
				Events     int               `json:"events"`
				WallMS     int64             `json:"wall_ms"`
				P95        map[string]string `json:"p95_time_to_start"`
				HostHours  float64           `json:"host_hours"`
				Passed     bool              `json:"passed"`
				Violations []string          `json:"violations,omitempty"`
			}
			var rows []row
			for _, spec := range specs {
				var res *scenario.Result
				var err error
				if checkDeterm {
					res, err = scenario.RunTwice(spec)
				} else {
					res, err = scenario.Run(spec)
				}
				if err != nil {
					return fmt.Errorf("scenario %s: %w", spec.Name, err)
				}
				p95 := map[string]string{}
				for class, d := range res.Report.P95TimeToStart {
					p95[string(class)] = d.Truncate(time.Millisecond).String()
				}
				r := row{
					Name: spec.Name, Seed: spec.Seed, Hash: res.Hash[:16], Events: res.Events,
					WallMS: res.WallTime.Milliseconds(), P95: p95,
					HostHours: res.Report.TotalHostHours,
					Passed:    len(res.Violations) == 0, Violations: res.Violations,
				}
				rows = append(rows, r)
				status := "PASS"
				if !r.Passed {
					status = "FAIL"
					failures++
				}
				_, _ = fmt.Fprintf(out, "%-26s %s  seed=%-3d events=%-7d wall=%-8s cost=%7.1fh  p95=%v\n",
					spec.Name, status, spec.Seed, res.Events, res.WallTime.Truncate(time.Millisecond), res.Report.TotalHostHours, p95)
				for _, v := range res.Violations {
					_, _ = fmt.Fprintf(out, "    ✗ %s\n", v)
				}
			}
			if reportPath != "" {
				if err := os.MkdirAll(filepath.Dir(reportPath), 0o755); err != nil {
					return fmt.Errorf("report dir: %w", err)
				}
				blob, err := json.MarshalIndent(rows, "", "  ")
				if err != nil {
					return fmt.Errorf("marshal report: %w", err)
				}
				if err := os.WriteFile(reportPath, blob, 0o644); err != nil {
					return fmt.Errorf("write report: %w", err)
				}
				_, _ = fmt.Fprintf(out, "report: %s\n", reportPath)
			}
			if failures > 0 {
				return fmt.Errorf("%d scenario(s) failed", failures)
			}
			_, _ = fmt.Fprintf(out, "all %d scenario(s) green; determinism double-run: %v\n", len(rows), checkDeterm)
			return nil
		},
	}
	run.Flags().StringVar(&dir, "scenarios", "./scenarios", "directory of scenario YAML files")
	run.Flags().StringVar(&name, "scenario", "", "single scenario name to run")
	run.Flags().BoolVar(&all, "all", false, "run the whole suite")
	run.Flags().BoolVar(&checkDeterm, "check-determinism", true, "run each scenario twice and require identical recorder hashes (I6)")
	run.Flags().StringVar(&reportPath, "report", "", "write a JSON report to this path")
	sim.AddCommand(run)
	return sim
}
