package scenario

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/ledger"
	"github.com/buildflow-dev/buildflow/internal/oracle"
	"github.com/buildflow-dev/buildflow/internal/recorder"
	"github.com/buildflow-dev/buildflow/internal/sim/engine"
	"github.com/buildflow-dev/buildflow/internal/sim/simcell"
	"github.com/buildflow-dev/buildflow/internal/sim/simcloud"
	"github.com/buildflow-dev/buildflow/internal/sim/simworkload"
)

// Result is everything a run produced: the report, the determinism hash,
// the parsed flight ledger, and every violation found by the invariant
// checkers or the scenario's assertions. A run passes iff Violations is
// empty.
type Result struct {
	Name       string
	Seed       uint64
	Hash       string
	Report     controller.Report
	Records    []recorder.Record
	Violations []string
	Events     int
	WallTime   time.Duration

	// Live handles for custom checks.
	Cloud    *simcloud.Cloud
	Cells    map[core.CellID]*simcell.Cell
	Workload *simworkload.Workload
	Brain    *controller.Brain
}

// Failed returns an error summarizing violations, or nil.
func (r *Result) Failed() error {
	if len(r.Violations) == 0 {
		return nil
	}
	return fmt.Errorf("scenario %s: %d violation(s):\n  - %s", r.Name, len(r.Violations), strings.Join(r.Violations, "\n  - "))
}

// Run executes one scenario once. Determinism (I6) is checked by RunTwice.
func Run(spec *Spec) (*Result, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	wallStart := time.Now()

	eng := engine.New(Anchor, spec.Seed)
	var buf bytes.Buffer
	rec := recorder.NewStream(eng.Clock(), &buf)
	rec.Record(recorder.KindRunMeta, map[string]any{"scenario": spec.Name, "seed": spec.Seed})

	res := &Result{Name: spec.Name, Seed: spec.Seed, Cells: make(map[core.CellID]*simcell.Cell)}
	violate := func(format string, args ...any) {
		res.Violations = append(res.Violations, fmt.Sprintf(format, args...))
	}

	// --- capacity plane ---
	phys := simcloud.DefaultPhysics()
	if d := spec.Cloud.BootP50.Std(); d > 0 {
		phys.BootP50 = d
	}
	if spec.Cloud.BootSigma > 0 {
		phys.BootSigma = spec.Cloud.BootSigma
	}
	if d := spec.Cloud.APILatency.Std(); d > 0 {
		phys.APILatency = d
	}
	phys.PhantomRate = spec.Cloud.PhantomRate
	phys.MaxFillPerOrder = spec.Cloud.MaxFillPerOrder
	phys.Quota = spec.Cloud.Quota
	cloud := simcloud.New(eng, phys)
	res.Cloud = cloud
	for _, w := range spec.Cloud.ICE {
		cloud.AddICE(simcloud.ICEWindow{
			InstanceType: w.InstanceType, Zone: w.Zone,
			From: Anchor.Add(w.From.Std()), Until: Anchor.Add(w.Until.Std()),
		})
	}
	for _, w := range spec.Cloud.Throttle {
		cloud.AddThrottle(simcloud.ThrottleWindow{From: Anchor.Add(w.From.Std()), Until: Anchor.Add(w.Until.Std())})
	}
	for _, r := range spec.Cloud.Reclaims {
		cloud.ScheduleReclaim(Anchor.Add(r.At.Std()), r.Fraction)
	}

	// --- brain + cells ---
	quiet := slog.New(slog.DiscardHandler)
	newBrain := func() *controller.Brain {
		opts := controller.Options{Logger: quiet}
		if f := spec.OracleErrorFactor; f > 0 && f != 1 {
			opts.PredictorWrap = func(p oracle.Predictor) oracle.Predictor {
				return oracle.ErrorInjector{Inner: p, Factor: f}
			}
		}
		return controller.New(eng.Clock(), rec, &spec.Config, cloud, opts)
	}
	brain := newBrain()
	res.Brain = brain

	arch := spec.Config.Pools[0].Arch
	wl := simworkload.New(eng, brain, arch)
	res.Workload = wl

	for _, cs := range spec.Config.Cells {
		cell := simcell.New(eng, cs.Name)
		if d := spec.JoinP50.Std(); d > 0 {
			cell.JoinP50 = d
		}
		cell.DurOf = wl.DurOf
		cell.PassOf = wl.PassOf
		res.Cells[cs.Name] = cell
		brain.RegisterCell(cs.Name, cell)
	}
	cloud.OnHostRunning = func(pool core.PoolKey, host core.HostID) {
		if c, ok := res.Cells[pool.Cell]; ok {
			c.HostArrives(pool, host)
		}
	}
	cloud.OnHostGone = func(host core.HostID, cause string) {
		for _, c := range cellsSorted(res.Cells) {
			c.HostDies(host, cause)
		}
	}
	cloud.OnHostQuiet = func(host core.HostID) {
		for _, c := range cellsSorted(res.Cells) {
			c.HostQuietRemove(host)
		}
	}

	// --- workload ---
	for _, w := range spec.Workload.Waves {
		wl.AddWave(w)
	}
	if tf := spec.Workload.TraceFile; tf != "" {
		if !filepath.IsAbs(tf) {
			tf = filepath.Join(spec.Dir, tf)
		}
		entries, err := loadTrace(tf)
		if err != nil {
			return nil, fmt.Errorf("scenario %s: %w", spec.Name, err)
		}
		wl.AddTrace(entries)
	}
	end := Anchor.Add(spec.Duration.Std())
	for _, cr := range spec.Workload.Crons {
		sched, err := cron.ParseStandard(cr.Spec)
		if err != nil {
			return nil, fmt.Errorf("scenario %s: cron %q: %w", spec.Name, cr.Spec, err)
		}
		// Register the calendar with the forecaster (horizon b)...
		for _, ck := range cronLedgerKeys(spec, cr) {
			if err := brain.Ledger().RegisterCron(cr.Spec, ck, float64(cr.Steps)); err != nil {
				return nil, err
			}
		}
		// ...and schedule the actual arrivals at each fire.
		for t := sched.Next(Anchor); t.Before(end); t = sched.Next(t) {
			w := cr.Wave
			w.At = config.Duration(t.Sub(Anchor))
			w.Steps = cr.Steps
			if w.Class == "" {
				w.Class = core.ClassScheduled
			}
			if cr.Deadline > 0 {
				w.Deadline = cr.Deadline
			}
			wl.AddWave(w)
		}
	}

	// --- weight changes (failover) ---
	for _, wc := range spec.WeightChanges {
		eng.Schedule(Anchor.Add(wc.At.Std()), "weight-change", func() {
			brain.SetCellWeight(wc.Cell, wc.Weight)
		})
	}

	// --- control loop + invariant checks every tick ---
	tick := spec.Tick.Std()
	if tick == 0 {
		tick = 15 * time.Second
	}
	ctx := context.Background()
	brainAlive := true
	// heldSubmits models the platform's durable ingest: arrivals during a
	// brain outage wait upstream and are redelivered on restart (I5).
	var heldSubmits []core.Step
	wl.SubmitVia(func(s core.Step) error {
		if !brainAlive {
			heldSubmits = append(heldSubmits, s)
			return nil
		}
		return brain.Submit(s)
	})
	var tickErr error
	eng.Every(tick, "brain-tick", func() {
		if !brainAlive || tickErr != nil {
			return
		}
		if err := brain.Tick(ctx); err != nil {
			tickErr = err
			eng.Stop()
			return
		}
		// I2 is audited inside Tick; re-audit here so a violation stops
		// the run even if Tick's semantics change.
		if err := brain.Book().Audit(); err != nil {
			violate("I2: %v", err)
			eng.Stop()
		}
		// I1 sensors at the destructive boundaries.
		if cloud.Violations() > 0 {
			violate("I1: %d receiptless destructive cloud calls", cloud.Violations())
			eng.Stop()
		}
		for _, c := range cellsSorted(res.Cells) {
			if c.Violations() > 0 {
				violate("I1: %d receiptless destructive cell calls", c.Violations())
				eng.Stop()
			}
		}
	})

	// --- brain kill (I5) ---
	if bk := spec.BrainKill; bk != nil {
		eng.Schedule(Anchor.Add(bk.At.Std()), "brain-kill", func() {
			brainAlive = false
		})
		eng.Schedule(Anchor.Add(bk.At.Std()+bk.RestartAfter.Std()), "brain-restart", func() {
			if err := rec.Flush(); err != nil {
				violate("recorder flush at restart: %v", err)
				return
			}
			past, err := recorder.NewReader(bytes.NewReader(buf.Bytes())).All()
			if err != nil {
				violate("recorder replay at restart: %v", err)
				return
			}
			nb := newBrain()
			for id, c := range res.Cells {
				nb.RegisterCell(id, c)
			}
			for _, wc := range spec.WeightChanges {
				if Anchor.Add(wc.At.Std()).Before(eng.Now()) {
					nb.SetCellWeight(wc.Cell, wc.Weight)
				}
			}
			if err := nb.Recover(ctx, past); err != nil {
				violate("I5: recovery failed: %v", err)
				return
			}
			// SimCell truth lookups keep working: durations live in the
			// workload, not the brain. Re-point the workload and deliver
			// the arrivals the platform held during the outage.
			wl.Rebind(nb)
			brain = nb
			res.Brain = nb
			brainAlive = true
			for _, s := range heldSubmits {
				if err := nb.Submit(s); err != nil {
					violate("I5: redelivery after restart failed: %v", err)
					break
				}
			}
			heldSubmits = nil
		})
	}

	// --- run ---
	res.Events = eng.Run(end)
	if tickErr != nil {
		violate("brain tick error: %v", tickErr)
	}
	if err := rec.Flush(); err != nil {
		return nil, fmt.Errorf("scenario %s: recorder: %w", spec.Name, err)
	}
	res.Hash = rec.Hash()
	res.WallTime = time.Since(wallStart)
	records, err := recorder.NewReader(bytes.NewReader(buf.Bytes())).All()
	if err != nil {
		return nil, fmt.Errorf("scenario %s: parse ledger: %w", spec.Name, err)
	}
	res.Records = records
	res.Report = brain.Report()

	checkInvariants(spec, res, violate)
	checkAssertions(spec, res, violate)
	for _, name := range spec.Assert.Custom {
		chk, ok := customChecks[name]
		if !ok {
			violate("unknown custom check %q", name)
			continue
		}
		if err := chk(spec, res); err != nil {
			violate("%s: %v", name, err)
		}
	}
	return res, nil
}

// RunTwice executes the scenario twice and enforces I6: byte-identical
// flight-recorder output for the same seed.
func RunTwice(spec *Spec) (*Result, error) {
	r1, err := Run(spec)
	if err != nil {
		return nil, err
	}
	r2, err := Run(spec)
	if err != nil {
		return nil, err
	}
	if r1.Hash != r2.Hash {
		r1.Violations = append(r1.Violations,
			fmt.Sprintf("I6: seed %d produced different recorder bytes across runs (%s vs %s)", spec.Seed, r1.Hash, r2.Hash))
	}
	// Belt over braces: a violation only the second run found would imply
	// divergent state even with equal hashes — surface it, never drop it.
	for _, v := range r2.Violations {
		found := false
		for _, w := range r1.Violations {
			if v == w {
				found = true
				break
			}
		}
		if !found {
			r1.Violations = append(r1.Violations, "second run only: "+v)
		}
	}
	return r1, nil
}

// checkInvariants applies the always-on end-of-run invariant sweep.
func checkInvariants(spec *Spec, res *Result, violate func(string, ...any)) {
	// I1: no PROTECTED step harmed by any Buildflow action.
	for _, c := range cellsSorted(res.Cells) {
		for _, k := range c.Killed() {
			switch {
			case k.Cause == simcell.KillPreempt && k.Step.Contract == core.PROTECTED:
				violate("I1: PROTECTED step %s preempted", k.Step.ID)
			case k.Cause == simcell.KillReclaim && k.Step.Contract == core.PROTECTED:
				violate("I1: PROTECTED step %s died to spot reclaim — PROTECTED must never be on spot (F5)", k.Step.ID)
			}
		}
	}
	// I3: bounded actuation churn — launches per minute never exceed the
	// demand-justified envelope: a fixed per-pool allowance plus the
	// largest target the controller ever justified from the forecast.
	bound := spec.Assert.MaxLaunchesPerMinute
	if bound == 0 {
		for range res.Brain.PoolKeys() {
			bound += 60
		}
		maxTarget := map[string]int{}
		for _, r := range res.Records {
			if r.Kind != recorder.KindDecision {
				continue
			}
			var p struct {
				Pool   core.PoolKey `json:"pool"`
				Target int          `json:"target"`
			}
			if err := json.Unmarshal(r.Payload, &p); err == nil {
				if p.Target > maxTarget[p.Pool.String()] {
					maxTarget[p.Pool.String()] = p.Target
				}
			}
		}
		for _, t := range maxTarget {
			bound += t
		}
	}
	launches := res.Cloud.Launches()
	sort.Slice(launches, func(i, j int) bool { return launches[i].Before(launches[j]) })
	lo := 0
	for hi := range launches {
		for launches[hi].Sub(launches[lo]) > time.Minute {
			lo++
		}
		if n := hi - lo + 1; n > bound {
			violate("I3: %d launches within one minute around %s exceeds bound %d (thundering herd)",
				n, launches[hi].Format("15:04:05"), bound)
			break
		}
	}
	// I4: SLO accounting consistent with the event log.
	recCounts := map[core.QoSClass]int{}
	for _, r := range res.Records {
		if r.Kind == recorder.KindSLOSample {
			var p struct {
				Class core.QoSClass `json:"class"`
			}
			if err := jsonUnmarshal(r.Payload, &p); err == nil {
				recCounts[p.Class]++
			}
		}
	}
	for class, n := range res.Report.Samples {
		if recCounts[class] < n {
			violate("I4: report has %d %s samples but ledger has %d", n, class, recCounts[class])
		}
	}
}

// checkAssertions applies the spec's end-of-run bounds. SLO and start
// counts are computed from the flight ledger, not the live brain's memory:
// the ledger is the authority that spans brain restarts (N5, I4).
func checkAssertions(spec *Spec, res *Result, violate func(string, ...any)) {
	waits := map[core.QoSClass][]time.Duration{}
	startedIDs := map[string]bool{}
	for _, r := range res.Records {
		if r.Kind != recorder.KindSLOSample {
			continue
		}
		var p struct {
			Step   string        `json:"step"`
			Class  core.QoSClass `json:"class"`
			WaitMS int64         `json:"wait_ms"`
		}
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			continue
		}
		waits[p.Class] = append(waits[p.Class], time.Duration(p.WaitMS)*time.Millisecond)
		startedIDs[p.Step] = true
	}
	for class, bound := range spec.Assert.P95TimeToStart {
		got := p95Durations(waits[class])
		if got > bound.Std() {
			violate("p95 time-to-start[%s] = %s exceeds SLO %s (N1)", class, got, bound.Std())
		}
	}
	if m := spec.Assert.MaxHostHours; m > 0 && res.Report.TotalHostHours > m {
		violate("cost proxy %.1f host-hours exceeds budget envelope %.1f", res.Report.TotalHostHours, m)
	}
	if res.Report.PendingSteps > spec.Assert.MaxPendingAtEnd {
		violate("pending at end = %d exceeds %d", res.Report.PendingSteps, spec.Assert.MaxPendingAtEnd)
	}
	if m := spec.Assert.MinStarted; m > 0 && len(startedIDs) < m {
		violate("only %d distinct steps started, want ≥ %d", len(startedIDs), m)
	}
	if spec.Assert.AllSubmitted && res.Workload.Rejected > 0 {
		violate("%d arrivals shed by backpressure", res.Workload.Rejected)
	}
	for _, qw := range spec.Assert.QuietWindows {
		from, until := Anchor.Add(qw.From.Std()), Anchor.Add(qw.Until.Std())
		for _, l := range res.Cloud.Launches() {
			if !l.Before(from) && l.Before(until) {
				violate("launch at %s inside quiet window [%s, %s] — lull liquidation repurchased (N3)",
					l.Format("15:04:05"), qw.From.Std(), qw.Until.Std())
				break
			}
		}
	}
}

func cellsSorted(m map[core.CellID]*simcell.Cell) []*simcell.Cell {
	ids := make([]core.CellID, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]*simcell.Cell, 0, len(ids))
	for _, id := range ids {
		out = append(out, m[id])
	}
	return out
}

// cronLedgerKeys expands a cron registration into the demand-ledger keys it
// forecasts under: one per (cell × tier in the wave's mix), scheduled class,
// on-demand lane.
func cronLedgerKeys(spec *Spec, cr CronReg) []ledger.Key {
	class := cr.Wave.Class
	if class == "" {
		class = core.ClassScheduled
	}
	tiers := []core.Tier{core.Tier1x}
	if len(cr.Wave.TierMix) > 0 {
		tiers = nil
		names := make([]string, 0, len(cr.Wave.TierMix))
		for t := range cr.Wave.TierMix {
			names = append(names, t)
		}
		sort.Strings(names)
		for _, t := range names {
			switch t {
			case "2", "2x":
				tiers = append(tiers, core.Tier2x)
			case "4", "4x":
				tiers = append(tiers, core.Tier4x)
			case "8", "8x":
				tiers = append(tiers, core.Tier8x)
			default:
				tiers = append(tiers, core.Tier1x)
			}
		}
	}
	out := make([]ledger.Key, 0, len(tiers)*len(spec.Config.Cells))
	for _, cellSpec := range spec.Config.Cells {
		for _, tier := range tiers {
			out = append(out, ledger.Key{
				Cell: cellSpec.Name, Tier: tier, Arch: spec.Config.Pools[0].Arch,
				Class: class, Lane: core.LaneOnDemand,
			})
		}
	}
	return out
}

func jsonUnmarshal(raw []byte, v any) error { return json.Unmarshal(raw, v) }

// loadTrace reads a recorded demand trace (JSONL of simworkload.TraceEntry).
func loadTrace(path string) ([]simworkload.TraceEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("trace: %w", err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var out []simworkload.TraceEntry
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var te simworkload.TraceEntry
		if err := json.Unmarshal([]byte(line), &te); err != nil {
			return nil, fmt.Errorf("trace %s: %w", path, err)
		}
		out = append(out, te)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("trace %s: %w", path, err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("trace %s: empty", path)
	}
	return out, nil
}
