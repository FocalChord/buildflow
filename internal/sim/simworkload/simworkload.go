// Package simworkload is the Wind Tunnel's demand plane (feature 13,
// SimWorkload): generated demand with weekly seasonality shapes, tenant
// burst waves (the 3,000-step Monday), cron impulses on the minute,
// size-tier mixes and heavy-tailed durations — plus the truth the oracle
// only estimates: each step's actual duration and outcome.
package simworkload

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/ledger"
	"github.com/buildflow-dev/buildflow/internal/sim/engine"
)

// Wave is a burst of arrivals spread over a window.
type Wave struct {
	// At is the wave start, offset from run start; Over spreads arrivals
	// uniformly across the window.
	At   config.Duration `json:"at"`
	Over config.Duration `json:"over,omitempty"`
	// Steps is the arrival count.
	Steps int `json:"steps"`
	// TierMix maps tier → weight (normalized internally). Empty = all 1x.
	TierMix map[string]float64 `json:"tier_mix,omitempty"`
	// Class defaults to interactive.
	Class core.QoSClass `json:"class,omitempty"`
	// ContractMix maps PROTECTED/RESTARTABLE/CHECKPOINTABLE → weight.
	// Empty = all RESTARTABLE.
	ContractMix map[string]float64 `json:"contract_mix,omitempty"`
	// Tenant defaults to "tenant-a".
	Tenant core.TenantID `json:"tenant,omitempty"`
	// Repos is how many distinct repos the wave draws from (cache
	// affinity realism); default 20.
	Repos int `json:"repos,omitempty"`
	// DurationP50/DurationSigma parameterize true lognormal durations.
	DurationP50   config.Duration `json:"duration_p50,omitempty"`
	DurationSigma float64         `json:"duration_sigma,omitempty"`
	// Deadline, if set, gives scheduled steps a completion window At+Deadline
	// from run start (deadline shifter input, feature 9).
	Deadline config.Duration `json:"deadline,omitempty"`
	// Repeat re-fires the wave every interval, Times times (0 = once).
	Repeat config.Duration `json:"repeat,omitempty"`
	Times  int             `json:"times,omitempty"`
	// PassRate is the true pass probability (default 0.85).
	PassRate float64 `json:"pass_rate,omitempty"`
	// LookaheadLead, if positive, registers a demand-ledger impulse this
	// far before each arrival (P8: webhooks and DAG lookahead precede
	// pods by seconds to minutes).
	LookaheadLead config.Duration `json:"lookahead_lead,omitempty"`
}

// Workload drives a Brain with generated demand and owns each step's truth.
type Workload struct {
	eng    *engine.Engine
	brain  *controller.Brain
	submit func(core.Step) error
	start  time.Time
	arch   core.Arch

	next  int
	truth map[core.StepID]stepTruth
	// Submitted counts total arrivals.
	Submitted int
	// Rejected counts backpressure sheds.
	Rejected int
}

type stepTruth struct {
	dur  time.Duration
	pass bool
}

// New returns a workload driving brain on eng. arch is the platform
// architecture steps request.
func New(eng *engine.Engine, brain *controller.Brain, arch core.Arch) *Workload {
	return &Workload{eng: eng, brain: brain, submit: brain.Submit, start: eng.Now(), arch: arch, truth: make(map[core.StepID]stepTruth)}
}

// SubmitVia reroutes arrivals through fn — the runner uses this to model
// the platform's durable ingest, which buffers submissions while the brain
// is down and redelivers on restart (I5: the control plane's inputs
// out-live the controller).
func (w *Workload) SubmitVia(fn func(core.Step) error) { w.submit = fn }

// DurOf implements SimCell's truth lookup.
func (w *Workload) DurOf(s core.Step) time.Duration {
	if t, ok := w.truth[s.ID]; ok {
		return t.dur
	}
	return 10 * time.Minute
}

// PassOf implements SimCell's outcome lookup.
func (w *Workload) PassOf(s core.Step) bool {
	if t, ok := w.truth[s.ID]; ok {
		return t.pass
	}
	return true
}

// AddWave schedules a wave's arrivals (and its repeats).
func (w *Workload) AddWave(v Wave) {
	if v.Steps <= 0 {
		return
	}
	fires := 1 + v.Times
	for f := range fires {
		base := v.At.Std() + time.Duration(f)*v.Repeat.Std()
		if v.Repeat == 0 && f > 0 {
			break
		}
		w.scheduleOne(v, base)
	}
}

func (w *Workload) scheduleOne(v Wave, base time.Duration) {
	rng := w.eng.Rand("workload")
	tiers, tierW := mixOf(v.TierMix, map[string]float64{"1": 1})
	contracts, contractW := mixOf(v.ContractMix, map[string]float64{"RESTARTABLE": 1})
	repos := v.Repos
	if repos <= 0 {
		repos = 20
	}
	class := v.Class
	if class == "" {
		class = core.ClassInteractive
	}
	tenant := v.Tenant
	if tenant == "" {
		tenant = "tenant-a"
	}
	p50 := v.DurationP50.Std()
	if p50 <= 0 {
		p50 = 8 * time.Minute
	}
	sigma := v.DurationSigma
	if sigma <= 0 {
		sigma = 0.6
	}
	passRate := v.PassRate
	if passRate <= 0 {
		passRate = 0.85
	}

	for range v.Steps {
		offset := base
		if v.Over > 0 {
			offset += time.Duration(rng.Float64() * float64(v.Over.Std()))
		}
		w.next++
		id := core.StepID(fmt.Sprintf("step-%07d", w.next))
		tier := tierOf(draw(rng, tiers, tierW))
		contract := contractOf(draw(rng, contracts, contractW))
		repo := fmt.Sprintf("repo-%03d", rng.IntN(repos))
		dur := time.Duration(rng.LogNormal(math.Log(float64(p50)), sigma))
		if dur < 5*time.Second {
			dur = 5 * time.Second
		}
		step := core.Step{
			ID: id, Tenant: tenant, Repo: repo, Name: "build",
			Tier: tier, Arch: w.arch, Class: class, Contract: contract,
			Timeout: 2 * time.Hour,
		}
		if v.Deadline > 0 {
			step.Deadline = w.start.Add(base + v.Deadline.Std())
		}
		w.truth[id] = stepTruth{dur: dur, pass: rng.Float64() < passRate}

		at := w.start.Add(offset)
		if v.LookaheadLead > 0 {
			leadAt := at.Add(-v.LookaheadLead.Std())
			if leadAt.After(w.eng.Now()) {
				w.eng.Schedule(leadAt, "lookahead", func() { w.registerImpulse(at, tier, class) })
			}
		}
		w.eng.Schedule(at, "arrival", func() {
			step.EnqueuedAt = w.eng.Now()
			if err := w.submit(step); err != nil {
				w.Rejected++
				return
			}
			w.Submitted++
		})
	}
}

// registerImpulse feeds a DAG-lookahead/webhook impulse to the ledger for
// each on-demand pool key the arrival could land in.
func (w *Workload) registerImpulse(at time.Time, tier core.Tier, class core.QoSClass) {
	for _, cell := range w.cells() {
		w.brain.Ledger().RegisterImpulse(ledger.Impulse{
			At:     at,
			Key:    ledger.Key{Cell: cell, Tier: tier, Arch: w.arch, Class: class, Lane: core.LaneOnDemand},
			Count:  1,
			Source: "dag",
		})
	}
}

func (w *Workload) cells() []core.CellID {
	var out []core.CellID
	seen := map[core.CellID]bool{}
	for _, k := range w.brain.PoolKeys() {
		if !seen[k.Cell] {
			seen[k.Cell] = true
			out = append(out, k.Cell)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func mixOf(m, def map[string]float64) ([]string, []float64) {
	if len(m) == 0 {
		m = def
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys) // deterministic draw order (I6)
	weights := make([]float64, len(keys))
	for i, k := range keys {
		weights[i] = m[k]
	}
	return keys, weights
}

func draw(rng *engine.Rand, keys []string, weights []float64) string {
	total := 0.0
	for _, w := range weights {
		total += w
	}
	x := rng.Float64() * total
	for i, w := range weights {
		x -= w
		if x < 0 {
			return keys[i]
		}
	}
	return keys[len(keys)-1]
}

func tierOf(s string) core.Tier {
	switch s {
	case "2", "2x":
		return core.Tier2x
	case "4", "4x":
		return core.Tier4x
	case "8", "8x":
		return core.Tier8x
	default:
		return core.Tier1x
	}
}

func contractOf(s string) core.Contract {
	switch s {
	case "PROTECTED":
		return core.PROTECTED
	case "CHECKPOINTABLE":
		return core.CHECKPOINTABLE
	default:
		return core.RESTARTABLE
	}
}

// Rebind points future submissions at a new brain — brain restart in
// brain_kill_midwave (I5). Truth (durations, outcomes) stays here, so
// running steps finish identically regardless of which brain observes them.
func (w *Workload) Rebind(b *controller.Brain) { w.brain = b }

// TraceEntry is one recorded arrival with its ground truth — the same
// shape the live E2E replays through ingest, so record and replay stay
// symmetric across the simulator and the real system (feature 12/13).
type TraceEntry struct {
	AtMS       int64     `json:"at_ms"`
	Step       core.Step `json:"step"`
	DurationMS int64     `json:"duration_ms"`
	Pass       bool      `json:"pass"`
}

// AddTrace schedules a recorded demand trace verbatim: arrivals at their
// recorded offsets, truths taken from the recording instead of drawn from
// a distribution ("replayed production traces", §4.8 SimWorkload).
func (w *Workload) AddTrace(entries []TraceEntry) {
	for _, te := range entries {
		w.truth[te.Step.ID] = stepTruth{
			dur:  time.Duration(te.DurationMS) * time.Millisecond,
			pass: te.Pass,
		}
		step := te.Step
		at := w.start.Add(time.Duration(te.AtMS) * time.Millisecond)
		w.eng.Schedule(at, "trace-arrival", func() {
			step.EnqueuedAt = w.eng.Now()
			if err := w.submit(step); err != nil {
				w.Rejected++
				return
			}
			w.Submitted++
		})
	}
}
