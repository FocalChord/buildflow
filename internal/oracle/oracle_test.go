package oracle_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/oracle"
)

func newOracle() *oracle.DurationOracle {
	return oracle.New(map[core.Tier]oracle.Estimate{
		core.Tier1x: {P50: 5 * time.Minute, P90: 20 * time.Minute},
		core.Tier8x: {P50: 30 * time.Minute, P90: 90 * time.Minute},
	})
}

func TestPriorUsedUntilEnoughSamples(t *testing.T) {
	o := newOracle()
	e := o.Predict("repo#unit", core.Tier1x)
	if e.Samples != 0 || e.P50 != 5*time.Minute {
		t.Fatalf("unseen key must use tier prior, got %+v", e)
	}
	for i := range 4 {
		o.Observe("repo#unit", time.Minute, true)
		if e := o.Predict("repo#unit", core.Tier1x); e.Samples != 0 {
			t.Fatalf("after %d samples prediction already empirical: %+v", i+1, e)
		}
	}
	o.Observe("repo#unit", time.Minute, true)
	if e := o.Predict("repo#unit", core.Tier1x); e.Samples != 5 || e.P50 != time.Minute {
		t.Fatalf("after 5 samples want empirical P50=1m, got %+v", e)
	}
}

func TestUnknownTierFallsBackToDescentPrior(t *testing.T) {
	o := newOracle()
	e := o.Predict("x#y", core.Tier4x) // no prior registered for 4x
	if e.P50 == 0 || e.P90 == 0 {
		t.Fatalf("descent prior must be non-zero, got %+v", e)
	}
}

func TestPercentilesFromHistory(t *testing.T) {
	o := newOracle()
	// 100 observations: 1..100 minutes.
	for i := 1; i <= 100; i++ {
		o.Observe("r#s", time.Duration(i)*time.Minute, true)
	}
	e := o.Predict("r#s", core.Tier1x)
	if e.P50 != 50*time.Minute {
		t.Fatalf("P50 = %v, want 50m", e.P50)
	}
	if e.P90 != 90*time.Minute {
		t.Fatalf("P90 = %v, want 90m", e.P90)
	}
}

func TestWindowSlides(t *testing.T) {
	o := newOracle()
	// Fill the window with 10m runs, then overwrite it entirely with 1m runs:
	// the old regime must age out completely.
	for range oracle.DefaultWindow {
		o.Observe("r#s", 10*time.Minute, true)
	}
	for range oracle.DefaultWindow {
		o.Observe("r#s", time.Minute, true)
	}
	if e := o.Predict("r#s", core.Tier1x); e.P90 != time.Minute {
		t.Fatalf("window did not slide: P90 = %v, want 1m", e.P90)
	}
}

func TestPredictRemaining(t *testing.T) {
	o := newOracle()
	for i := 1; i <= 100; i++ {
		o.Observe("r#s", time.Duration(i)*time.Minute, true)
	}
	// P50 = 50m, P90 = 90m.
	cases := []struct {
		elapsed time.Duration
		want    time.Duration
	}{
		{10 * time.Minute, 40 * time.Minute},  // before P50: P50 − elapsed
		{60 * time.Minute, 30 * time.Minute},  // past P50: P90 − elapsed
		{100 * time.Minute, 20 * time.Minute}, // past P90: tail = (P90−P50)/2
	}
	for _, tc := range cases {
		if got := o.PredictRemaining("r#s", core.Tier1x, tc.elapsed); got != tc.want {
			t.Fatalf("PredictRemaining(elapsed=%v) = %v, want %v", tc.elapsed, got, tc.want)
		}
	}
}

func TestPassRate(t *testing.T) {
	o := newOracle()
	if got := o.PassRate("never#seen"); got != 0.9 {
		t.Fatalf("default pass rate = %v, want 0.9", got)
	}
	for i := range 10 {
		o.Observe("r#s", time.Minute, i%5 != 0) // 8 of 10 pass
	}
	if got := o.PassRate("r#s"); got != 0.8 {
		t.Fatalf("pass rate = %v, want 0.8", got)
	}
}

func TestErrorInjectorScalesBothDirections(t *testing.T) {
	o := newOracle()
	for i := 1; i <= 100; i++ {
		o.Observe("r#s", time.Duration(i)*time.Minute, true)
	}
	over := oracle.ErrorInjector{Inner: o, Factor: 3}
	under := oracle.ErrorInjector{Inner: o, Factor: 1.0 / 3.0}
	if got := over.Predict("r#s", core.Tier1x).P50; got != 150*time.Minute {
		t.Fatalf("3x P50 = %v, want 150m", got)
	}
	if got := under.Predict("r#s", core.Tier1x).P50; got < 16*time.Minute || got > 17*time.Minute {
		t.Fatalf("1/3x P50 = %v, want ~16m40s", got)
	}
	if got := over.PassRate("r#s"); got != o.PassRate("r#s") {
		t.Fatalf("injector must not perturb outcomes: %v", got)
	}
}

func TestManyKeysStayIndependent(t *testing.T) {
	o := newOracle()
	for k := range 50 {
		key := fmt.Sprintf("repo%d#step", k)
		for range 10 {
			o.Observe(key, time.Duration(k+1)*time.Minute, true)
		}
	}
	for k := range 50 {
		key := fmt.Sprintf("repo%d#step", k)
		if e := o.Predict(key, core.Tier1x); e.P50 != time.Duration(k+1)*time.Minute {
			t.Fatalf("key %s P50 = %v, want %dm", key, e.P50, k+1)
		}
	}
}
