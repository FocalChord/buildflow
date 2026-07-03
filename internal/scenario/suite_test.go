package scenario_test

import (
	"path/filepath"
	"testing"

	"github.com/buildflow-dev/buildflow/internal/scenario"
)

// TestScenarioSuite runs every named world in /scenarios with the full
// invariant set (I1–I5 in-run, I6 via double-run hash equality). This is
// the regression suite of goal §5 — the same set `make scenarios` runs via
// the CLI.
func TestScenarioSuite(t *testing.T) {
	dir, err := filepath.Abs("../../scenarios")
	if err != nil {
		t.Fatal(err)
	}
	specs, err := scenario.LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(specs) < 13 {
		t.Fatalf("only %d scenarios found, the suite requires all of goal §5", len(specs))
	}
	for _, spec := range specs {
		t.Run(spec.Name, func(t *testing.T) {
			res, err := scenario.RunTwice(spec)
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			if err := res.Failed(); err != nil {
				t.Fatalf("%v\nreport: %+v", err, res.Report)
			}
			t.Logf("%s: events=%d wall=%s p95=%v cost=%.1f host-hours",
				spec.Name, res.Events, res.WallTime, res.Report.P95TimeToStart, res.Report.TotalHostHours)
		})
	}
}
