// Package oracle implements the Duration & Outcome Oracle (feature 2, P4):
// per-(repo, step) empirical predictions of run time and pass rate, trained
// continuously on the platform's own history. v1 ships the statistical
// implementation — per-key percentile estimates over a bounded sample window
// with per-tier priors — behind a shape that a learned model can replace
// later (docs/roadmap.md).
package oracle

import (
	"sort"
	"time"

	"github.com/buildflow-dev/buildflow/internal/core"
)

// Estimate is a duration prediction. P50 drives cohort packing; P90 drives
// drain deadlines and warm-pool sizing tails (F4).
type Estimate struct {
	P50 time.Duration `json:"p50"`
	P90 time.Duration `json:"p90"`
	// Samples is how many observations back this estimate; 0 means the
	// per-tier prior was used.
	Samples int `json:"samples"`
}

// DefaultWindow is the per-key sample window. Old behavior ages out as the
// window slides; big enough for stable percentiles, small enough to track
// a repo's drift.
const DefaultWindow = 128

// minSamples is how many observations a key needs before its own history
// outranks the tier prior.
const minSamples = 5

// DurationOracle predicts durations and outcomes per oracle key
// (core.Step.OracleKey). It is not safe for concurrent use; the control
// loop owns it (I6).
type DurationOracle struct {
	window  int
	keys    map[string]*history
	priors  map[core.Tier]Estimate
	descent Estimate // last-resort prior when the tier is unknown
}

type history struct {
	durations []time.Duration // ring buffer, insertion order
	next      int
	full      bool
	passes    int
	runs      int
}

// New returns an oracle with the given per-tier priors. Priors express the
// operator's only duty here: a rough starting distribution per tier until
// history accumulates (N8: everything else is learned).
func New(priors map[core.Tier]Estimate) *DurationOracle {
	o := &DurationOracle{
		window:  DefaultWindow,
		keys:    make(map[string]*history),
		priors:  make(map[core.Tier]Estimate, len(priors)),
		descent: Estimate{P50: 10 * time.Minute, P90: 40 * time.Minute},
	}
	for t, e := range priors {
		o.priors[t] = e
	}
	return o
}

// Observe records a completed run of key: its duration and outcome.
func (o *DurationOracle) Observe(key string, d time.Duration, passed bool) {
	h, ok := o.keys[key]
	if !ok {
		h = &history{durations: make([]time.Duration, 0, o.window)}
		o.keys[key] = h
	}
	if len(h.durations) < o.window {
		h.durations = append(h.durations, d)
	} else {
		h.durations[h.next] = d
		h.full = true
	}
	h.next = (h.next + 1) % o.window
	h.runs++
	if passed {
		h.passes++
	}
}

// Predict returns the duration estimate for key, falling back to the tier
// prior below minSamples. Predictions are deterministic functions of the
// observation history (I6).
func (o *DurationOracle) Predict(key string, tier core.Tier) Estimate {
	h, ok := o.keys[key]
	if !ok || len(h.durations) < minSamples {
		if p, ok := o.priors[tier]; ok {
			return p
		}
		return o.descent
	}
	sorted := make([]time.Duration, len(h.durations))
	copy(sorted, h.durations)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return Estimate{
		P50:     percentile(sorted, 0.50),
		P90:     percentile(sorted, 0.90),
		Samples: len(sorted),
	}
}

// PredictRemaining estimates residual run time for a step that has already
// run for elapsed — the drain-selection signal (F4: drain by predicted
// residual work, not age). Heavy tails mean a step past its P50 is more
// likely long than done, so the residual steps up to the P90 horizon rather
// than to zero.
func (o *DurationOracle) PredictRemaining(key string, tier core.Tier, elapsed time.Duration) time.Duration {
	e := o.Predict(key, tier)
	if rem := e.P50 - elapsed; rem > 0 {
		return rem
	}
	if rem := e.P90 - elapsed; rem > 0 {
		return rem
	}
	// Beyond P90: assume another decile's worth of tail, floored.
	tail := (e.P90 - e.P50) / 2
	if tail < time.Minute {
		tail = time.Minute
	}
	return tail
}

// PassRate returns the observed pass fraction for key, defaulting to 0.9
// for unseen keys (the platform-wide norm is mostly-green builds).
func (o *DurationOracle) PassRate(key string) float64 {
	h, ok := o.keys[key]
	if !ok || h.runs == 0 {
		return 0.9
	}
	return float64(h.passes) / float64(h.runs)
}

// percentile takes the nearest-rank percentile of a sorted slice.
func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(q*float64(len(sorted))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// Predictor is the read side of the oracle. The error injector below wraps
// it; consumers that only read should accept this interface.
type Predictor interface {
	// Predict returns the duration estimate for key at the given tier.
	Predict(key string, tier core.Tier) Estimate
	// PredictRemaining estimates residual run time after elapsed.
	PredictRemaining(key string, tier core.Tier, elapsed time.Duration) time.Duration
	// PassRate returns the predicted pass probability for key.
	PassRate(key string) float64
}

// ErrorInjector scales an inner predictor's duration estimates by Factor —
// the Wind Tunnel's oracle-error scenario hook (§4.8: "the Duration Oracle
// being wrong is a scenario to survive, not a bug to assume away").
// Factor 3.0 makes the oracle over-predict 3x; 1/3.0 under-predicts 3x.
type ErrorInjector struct {
	Inner  Predictor
	Factor float64
}

// Predict implements Predictor with scaled estimates.
func (e ErrorInjector) Predict(key string, tier core.Tier) Estimate {
	in := e.Inner.Predict(key, tier)
	return Estimate{
		P50:     time.Duration(float64(in.P50) * e.Factor),
		P90:     time.Duration(float64(in.P90) * e.Factor),
		Samples: in.Samples,
	}
}

// PredictRemaining implements Predictor with scaled estimates.
func (e ErrorInjector) PredictRemaining(key string, tier core.Tier, elapsed time.Duration) time.Duration {
	// Scale the underlying estimate, not the output: the residual logic
	// itself must see the wrong world, exactly as production would.
	scaled := time.Duration(float64(e.Inner.PredictRemaining(key, tier, time.Duration(float64(elapsed)/e.Factor))) * e.Factor)
	return scaled
}

// PassRate implements Predictor; outcome predictions are not perturbed.
func (e ErrorInjector) PassRate(key string) float64 { return e.Inner.PassRate(key) }
