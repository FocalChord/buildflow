package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/inventory"
	"github.com/buildflow-dev/buildflow/internal/ledger"
	"github.com/buildflow-dev/buildflow/internal/oracle"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
	"github.com/buildflow-dev/buildflow/internal/placer"
	"github.com/buildflow-dev/buildflow/internal/qos"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// MaxRequeues is the per-step preemption/requeue budget (feature 7: strict
// retry budgets). Derived-constant candidate; v1 fixes it platform-wide.
const MaxRequeues = 2

// inboxCap bounds the ingest queue (production bar: bounded queues in
// every loop). Beyond it, Submit sheds with ErrBackpressure.
const inboxCap = 100_000

// ErrBackpressure is returned by Submit when the ingest inbox is full.
var ErrBackpressure = errors.New("controller: ingest inbox full")

// holdHorizon is the forecast window consulted when disposing of drained
// hosts (Appendix A: soft_delete_grace_period → forecast-conditional hold).
const holdHorizon = 30 * time.Minute

type poolRuntime struct {
	key      core.PoolKey
	spec     config.PoolSpec
	derived  config.Derived
	bucket   *bucket
	breakers []*breaker // one per fallback rung
	// rungOf remembers which rung each open order was placed on.
	rungOf map[core.OrderID]int
	// orderPlaced remembers placement instants for lead-time observation.
	orderPlaced map[core.OrderID]time.Time
	// stopped hosts parked for warm resume, in stop order.
	stopped []core.HostID
	// resuming tracks hosts between Start and their join event.
	resuming map[core.HostID]bool
}

type stepMeta struct {
	step       core.Step
	pool       core.PoolKey
	enqueuedAt time.Time
	started    bool
}

// Brain is the federated control plane (feature 11): one instance owns the
// demand ledger, order books, inventory positions, and placement decisions
// for every cell, while cells execute locally. It is driven by Tick from a
// single goroutine; Submit is the only concurrent entry point (bounded
// inbox). Its death harms nothing: it holds no leases, and recovery
// reconciles from the flight recorder plus the world (N2, I5).
type Brain struct {
	clk   clock.Clock
	rec   recorder.Recorder
	log   *slog.Logger
	cfg   *config.Config
	caps  contracts.Capabilities
	cloud CloudPort
	cells map[core.CellID]CellPort

	ledger *ledger.Ledger
	oracle *oracle.DurationOracle
	pred   oracle.Predictor
	book   *orderbook.Book
	inv    *inventory.Manager
	placer *placer.Placer
	meter  *qos.Meter
	guard  *contracts.Guard

	pools   map[core.PoolKey]*poolRuntime
	weights map[core.CellID]float64

	mu    sync.Mutex
	inbox []core.Step

	steps    map[core.StepID]*stepMeta
	requeues map[core.StepID]int

	// stats for reports and health.
	sloSamples map[core.QoSClass][]time.Duration
	hostSecs   map[core.PoolKey]float64
	lastTick   time.Time
}

// Options carries optional Brain dependencies.
type Options struct {
	// PredictorWrap decorates the brain's own oracle for predictions
	// (oracle_wrong error injection); nil uses the oracle directly.
	PredictorWrap func(oracle.Predictor) oracle.Predictor
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// New wires a Brain from its configuration and ports. Cells are registered
// with RegisterCell before the first Tick.
func New(clk clock.Clock, rec recorder.Recorder, cfg *config.Config, cloud CloudPort, opts Options) *Brain {
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	orc := oracle.New(map[core.Tier]oracle.Estimate{
		core.Tier1x: {P50: 5 * time.Minute, P90: 20 * time.Minute},
		core.Tier2x: {P50: 8 * time.Minute, P90: 30 * time.Minute},
		core.Tier4x: {P50: 15 * time.Minute, P90: 45 * time.Minute},
		core.Tier8x: {P50: 30 * time.Minute, P90: 90 * time.Minute},
	})
	pred := oracle.Predictor(orc)
	if opts.PredictorWrap != nil {
		pred = opts.PredictorWrap(pred)
	}
	b := &Brain{
		clk:        clk,
		rec:        rec,
		log:        log,
		cfg:        cfg,
		caps:       contracts.Capabilities{}, // v1: no checkpoint engine (§4.4)
		cloud:      cloud,
		cells:      make(map[core.CellID]CellPort),
		ledger:     ledger.New(clk),
		oracle:     orc,
		pred:       pred,
		book:       orderbook.New(clk, rec),
		inv:        inventory.New(clk),
		meter:      qos.New(clk, cfg.Tenancy.BurstCredits, cfg.Tenancy.RefillPerMinute),
		pools:      make(map[core.PoolKey]*poolRuntime),
		weights:    make(map[core.CellID]float64),
		steps:      make(map[core.StepID]*stepMeta),
		requeues:   make(map[core.StepID]int),
		sloSamples: make(map[core.QoSClass][]time.Duration),
		hostSecs:   make(map[core.PoolKey]float64),
		lastTick:   clk.Now(),
	}
	b.placer = placer.New(clk, pred, b.meter, b.caps.Effective)
	b.guard = contracts.NewGuard(clk, b.placer, budgetLedger{b}, rec, b.caps)

	for _, cell := range cfg.Cells {
		b.weights[cell.Name] = cell.Weight
		for _, ps := range cfg.Pools {
			key := ps.Key(cell.Name)
			derived := config.Derive(b.strictestPolicy(), ps)
			pr := &poolRuntime{
				key:         key,
				spec:        ps,
				derived:     derived,
				bucket:      newBucket(clk, derived.LaunchBurst, derived.LaunchRefillPerMin),
				rungOf:      make(map[core.OrderID]int),
				orderPlaced: make(map[core.OrderID]time.Time),
				resuming:    make(map[core.HostID]bool),
			}
			for range ps.Fallback {
				pr.breakers = append(pr.breakers, newBreaker(clk, derived.BreakerThreshold, derived.BreakerHold))
			}
			b.pools[key] = pr
			b.inv.Configure(key, derived.Tuning)
		}
	}
	rec.Record(recorder.KindRunMeta, map[string]any{
		"pools":   len(b.pools),
		"cells":   len(cfg.Cells),
		"classes": len(cfg.Classes),
	})
	return b
}

// strictestPolicy picks the most latency-sensitive configured class to
// derive pool-level actuation parameters (pools serve multiple classes; the
// strictest one sets the pace).
func (b *Brain) strictestPolicy() config.ClassPolicy {
	if p, ok := b.cfg.Classes[core.ClassInteractive]; ok {
		return p
	}
	for _, class := range []core.QoSClass{core.ClassScheduled} {
		if p, ok := b.cfg.Classes[class]; ok {
			return p
		}
	}
	return config.ClassPolicy{SLOP95TimeToStart: config.Duration(time.Minute), Posture: config.PostureBalanced}
}

// budgetLedger adapts the brain's requeue accounting to contracts.BudgetView.
type budgetLedger struct{ b *Brain }

// RemainingRequeues implements contracts.BudgetView.
func (bl budgetLedger) RemainingRequeues(id core.StepID) int {
	return MaxRequeues - bl.b.requeues[id]
}

// RegisterCell attaches a cell's execution port.
func (b *Brain) RegisterCell(id core.CellID, port CellPort) { b.cells[id] = port }

// SetCellWeight adjusts routing weights at runtime (cell_failover).
func (b *Brain) SetCellWeight(id core.CellID, w float64) { b.weights[id] = w }

// Ledger exposes the demand ledger for ingest adapters (crons, impulses).
func (b *Brain) Ledger() *ledger.Ledger { return b.ledger }

// Oracle exposes the duration oracle for ingest adapters (history import).
func (b *Brain) Oracle() *oracle.DurationOracle { return b.oracle }

// Book exposes the order book for audits (I2 is checked from outside too).
func (b *Brain) Book() *orderbook.Book { return b.book }

// Guard exposes the N2 guard (metrics, tests).
func (b *Brain) Guard() *contracts.Guard { return b.guard }

type arrivalPayload struct {
	Step core.Step `json:"step"`
}

// Submit queues a step arrival for the next tick. Safe for concurrent use;
// sheds beyond inboxCap (bounded queues everywhere). Acceptance IS the
// durable demand.arrival record: a submission the brain acknowledged can
// always be recovered from the flight ledger, even if the brain dies
// before ingesting it (I5). The record doubles as the replay trace format.
func (b *Brain) Submit(s core.Step) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.inbox) >= inboxCap {
		return fmt.Errorf("%w: %d queued", ErrBackpressure, len(b.inbox))
	}
	b.rec.Record(recorder.KindDemandArrival, arrivalPayload{Step: s})
	b.inbox = append(b.inbox, s)
	return nil
}

// routeCell picks the target cell for a step: highest weight wins, name
// breaks ties (deterministic, I6). Weight 0 excludes a cell (failover).
func (b *Brain) routeCell() core.CellID {
	var best core.CellID
	bestW := 0.0
	for _, cs := range b.cfg.Cells {
		w := b.weights[cs.Name]
		if w > bestW || (w == bestW && w > 0 && (best == "" || cs.Name < best)) {
			best, bestW = cs.Name, w
		}
	}
	if best == "" && len(b.cfg.Cells) > 0 {
		best = b.cfg.Cells[0].Name // all weights zero: hold the first cell
	}
	return best
}

// routePool picks the pool for a step within a cell: spot lane when a spot
// pool exists and the effective contract permits (feature 7), else
// on-demand. PROTECTED is structurally excluded from spot (F5).
func (b *Brain) routePool(cell core.CellID, s core.Step) (core.PoolKey, error) {
	spot := core.PoolKey{Cell: cell, Tier: s.Tier, Arch: s.Arch, Lane: core.LaneSpot}
	if _, ok := b.pools[spot]; ok && b.caps.Effective(s.Contract) != core.PROTECTED {
		return spot, nil
	}
	od := core.PoolKey{Cell: cell, Tier: s.Tier, Arch: s.Arch, Lane: core.LaneOnDemand}
	if _, ok := b.pools[od]; !ok {
		return core.PoolKey{}, fmt.Errorf("controller: no pool for tier %s arch %s in cell %s (add it to pools in config)", s.Tier, s.Arch, cell)
	}
	return od, nil
}

type stepStatePayload struct {
	Step  core.StepID  `json:"step"`
	State string       `json:"state"`
	Pool  core.PoolKey `json:"pool,omitzero"`
	Host  core.HostID  `json:"host,omitempty"`
	Note  string       `json:"note,omitempty"`
}

// Tick runs one control round: ingest, events, forecasts, targets, orders,
// placement, drains, dispositions. It is the entire brain; everything it
// does is recorded (N5).
func (b *Brain) Tick(ctx context.Context) error {
	now := b.clk.Now()
	b.accrueHostSeconds(now)

	if err := b.ingest(); err != nil {
		return err
	}
	if err := b.drainCloudEvents(ctx); err != nil {
		return err
	}
	if err := b.drainCellEvents(ctx); err != nil {
		return err
	}
	b.ledger.Tick()
	b.meter.Tick()

	for _, key := range b.poolKeys() {
		pr := b.pools[key]
		// Expire stalled orders (ice_windup: no ghost asks) and release
		// the ask for fallback re-placement.
		for _, o := range b.book.Tick(key) {
			delete(pr.orderPlaced, o.ID)
			rung := pr.rungOf[o.ID]
			delete(pr.rungOf, o.ID)
			pr.breakers[rung].fail()
			_ = b.cloud.CancelOrder(ctx, key, o.ID)
		}
		b.applyTarget(ctx, pr)
		b.place(ctx, pr)
		b.rotate(ctx, pr)
		b.dispose(ctx, pr)
	}
	if err := b.book.Audit(); err != nil {
		// An I2 violation is a bug, never a condition to operate through.
		b.rec.Record(recorder.KindInvariantBreach, map[string]string{"invariant": "I2", "detail": err.Error()})
		return fmt.Errorf("controller: %w", err)
	}
	b.lastTick = now
	return nil
}

func (b *Brain) ingest() error {
	b.mu.Lock()
	batch := b.inbox
	b.inbox = nil
	b.mu.Unlock()
	for _, s := range batch {
		cell := b.routeCell()
		pool, err := b.routePool(cell, s)
		if err != nil {
			return err
		}
		b.ledger.Observe(ledger.KeyOf(cell, s, pool.Lane))
		if err := b.placer.Enqueue(pool, s); err != nil {
			// Lane backstop tripping means routing is buggy; refuse loudly.
			return err
		}
		b.steps[s.ID] = &stepMeta{step: s, pool: pool, enqueuedAt: s.EnqueuedAt}
		if b.steps[s.ID].enqueuedAt.IsZero() {
			b.steps[s.ID].enqueuedAt = b.clk.Now()
		}
		b.rec.Record(recorder.KindStepState, stepStatePayload{Step: s.ID, State: "queued", Pool: pool})
	}
	return nil
}

func (b *Brain) drainCloudEvents(ctx context.Context) error {
	events, err := b.cloud.Events(ctx)
	if err != nil {
		return fmt.Errorf("controller: cloud events: %w", err)
	}
	for _, ev := range events {
		pr, ok := b.pools[ev.Pool]
		if !ok {
			continue
		}
		switch ev.Kind {
		case CloudFill:
			err := b.book.Fill(ev.Pool, ev.Order, ev.Host)
			switch {
			case err == nil:
				if placed, ok := pr.orderPlaced[ev.Order]; ok {
					b.inv.ObserveLeadTime(ev.Pool, b.clk.Now().Sub(placed))
				}
				pr.breakers[pr.rungOf[ev.Order]].ok()
			case errors.Is(err, orderbook.ErrOrderClosed):
				// Late fill: host credited as surplus; next target pass
				// will drain it or use it.
			case errors.Is(err, orderbook.ErrDuplicateFill):
				// Replayed provider event; ignore.
			default:
				b.book.AdoptHost(ev.Pool, ev.Host) // unknown order: world truth wins
			}
		case CloudOrderFailed:
			rung := pr.rungOf[ev.Order]
			delete(pr.rungOf, ev.Order)
			delete(pr.orderPlaced, ev.Order)
			if err := b.book.Fail(ev.Pool, ev.Order, ev.Reason); err == nil {
				pr.breakers[rung].fail()
			}
			// Fallback within the same decision (N4): re-place happens in
			// this very tick's place() pass.
		case CloudSpotReclaim, CloudHostLost:
			b.hostGone(ev.Pool, ev.Host, string(ev.Kind))
		case CloudHostStopped:
			// Stop completed; host already parked in pr.stopped.
		}
	}
	return nil
}

// hostGone handles a host disappearing out from under us: requeue what the
// contracts permit, mourn what they do not.
func (b *Brain) hostGone(pool core.PoolKey, host core.HostID, cause string) {
	steps := b.placer.RemoveHost(pool, host)
	b.book.HostGone(pool, host)
	for _, s := range steps {
		meta := b.steps[s.ID]
		if b.caps.Effective(s.Contract) != core.PROTECTED && b.requeues[s.ID] < MaxRequeues {
			b.requeues[s.ID]++
			if meta != nil {
				meta.started = false
			}
			if err := b.placer.Enqueue(pool, s); err == nil {
				b.rec.Record(recorder.KindStepState, stepStatePayload{Step: s.ID, State: "requeued", Pool: pool, Note: cause})
				continue
			}
		}
		if s.Contract == core.PROTECTED {
			// A PROTECTED step died with its host. If Buildflow caused the
			// termination the guard failed and I1 is breached; a cloud-side
			// loss is mourned but not an invariant break. The recorder
			// distinguishes the two via guard denial history.
			b.rec.Record(recorder.KindStepState, stepStatePayload{Step: s.ID, State: "lost", Pool: pool, Host: host, Note: "PROTECTED step lost to " + cause})
		} else {
			b.rec.Record(recorder.KindStepState, stepStatePayload{Step: s.ID, State: "failed", Pool: pool, Note: "requeue budget exhausted after " + cause})
		}
		delete(b.steps, s.ID)
	}
}

func (b *Brain) drainCellEvents(ctx context.Context) error {
	for _, cellID := range b.cellIDs() {
		events, err := b.cells[cellID].Events(ctx)
		if err != nil {
			return fmt.Errorf("controller: cell %s events: %w", cellID, err)
		}
		for _, ev := range events {
			pr, ok := b.pools[ev.Pool]
			if !ok {
				continue
			}
			switch ev.Kind {
			case CellHostJoined:
				delete(pr.resuming, ev.Host)
				b.placer.AddHost(ev.Pool, ev.Host, pr.spec.SlotsPerHost)
				b.book.AdoptHost(ev.Pool, ev.Host) // no-op if already credited
			case CellStepFinished:
				step, startedAt, ok := b.placer.StepFinished(ev.Host, ev.Step)
				if !ok {
					// The world finished a step this brain never started —
					// shadow mode, or a completion racing recovery. Withdraw
					// it from the queue so it stops counting as demand.
					if b.placer.Withdraw(ev.Pool, ev.Step) {
						b.rec.Record(recorder.KindStepState, stepStatePayload{Step: ev.Step, State: "finished", Pool: ev.Pool, Note: "completed externally before placement"})
						delete(b.steps, ev.Step)
						delete(b.requeues, ev.Step)
					}
					continue
				}
				b.oracle.Observe(step.OracleKey(), b.clk.Now().Sub(startedAt), ev.Passed)
				b.rec.Record(recorder.KindStepState, stepStatePayload{Step: step.ID, State: "finished", Pool: ev.Pool, Host: ev.Host})
				delete(b.steps, step.ID)
				delete(b.requeues, step.ID)
			case CellHostLeft:
				b.hostGone(ev.Pool, ev.Host, "host-left")
			}
		}
	}
	return nil
}

type decisionPayload struct {
	Pool         core.PoolKey `json:"pool"`
	ForecastMean float64      `json:"forecast_mean"`
	ForecastStd  float64      `json:"forecast_std"`
	BusySlots    int          `json:"busy_slots"`
	Pending      int          `json:"pending"`
	Target       int          `json:"target"`
	Running      int          `json:"running"`
	Outstanding  int          `json:"outstanding"`
	Note         string       `json:"note,omitempty"`
}

// applyTarget computes the pool's warm target from forecast + error term
// and reconciles the order book toward it (F1, F3).
func (b *Brain) applyTarget(ctx context.Context, pr *poolRuntime) {
	now := b.clk.Now()
	lead := b.inv.LeadTime(pr.key)

	var mean, variance float64
	for _, class := range b.classKeys() {
		k := ledger.Key{Cell: pr.key.Cell, Tier: pr.key.Tier, Arch: pr.key.Arch, Class: class, Lane: pr.key.Lane}
		m, s := b.ledger.ForecastWindow(k, now, maxDur(lead, ledger.SlotDuration))
		mean += m
		variance += s * s
	}

	busy := 0
	for _, h := range b.placer.Hosts(pr.key) {
		used, _ := b.placer.HostLoad(pr.key, h)
		busy += used
	}
	pending := b.placer.EligiblePending(pr.key)

	target := b.inv.Target(pr.key, inventory.Demand{
		Mean:       mean + float64(busy),
		Std:        math.Sqrt(variance),
		PendingNow: pending,
	}, pr.spec.SlotsPerHost)

	b.book.SetTarget(pr.key, target)
	b.rec.Record(recorder.KindDecision, decisionPayload{
		Pool: pr.key, ForecastMean: mean, ForecastStd: math.Sqrt(variance),
		BusySlots: busy, Pending: pending, Target: target,
		Running: b.book.Running(pr.key), Outstanding: b.book.Outstanding(pr.key),
	})

	// Reconcile downward: drain surplus, gently (I3: bounded churn).
	active := 0
	draining := 0
	for _, h := range b.placer.Hosts(pr.key) {
		if b.placer.Draining(pr.key, h) {
			draining++
		} else {
			active++
		}
	}
	if active > target {
		n := pr.bucket.take(active - target)
		for _, h := range b.placer.SelectDrain(pr.key, n) {
			b.placer.SetDraining(pr.key, h, true)
			_ = b.taint(ctx, pr.key, h, true)
			b.rec.Record(recorder.KindDrainDecision, map[string]any{"pool": pr.key, "host": h, "why": "surplus"})
		}
	} else if active < target && draining > 0 {
		// Claim ladder rung zero: untaint before buying (Appendix A.1,
		// "the one Escalator instinct Buildflow keeps and promotes").
		need := target - active
		for _, h := range b.drainingHosts(pr.key) {
			if need == 0 {
				break
			}
			b.placer.SetDraining(pr.key, h, false)
			_ = b.taint(ctx, pr.key, h, false)
			b.rec.Record(recorder.KindDrainDecision, map[string]any{"pool": pr.key, "host": h, "why": "untaint-rebound"})
			need--
		}
	}
}

// place serves the pool's positive gap down the claim ladder: resume
// stopped hosts, then cold orders on the first healthy fallback rung, all
// under the actuation token bucket (N3). The bucket's capacity scales with
// the pool target so a legitimate Monday scale-out is not throttled, while
// recovery after a drought stays a ramp proportional to the fleet, never a
// herd (ice_windup).
func (b *Brain) place(ctx context.Context, pr *poolRuntime) {
	pr.bucket.scaleCapacity(float64(b.book.Target(pr.key)))
	gap := b.book.Gap(pr.key)
	if gap <= 0 {
		b.assign(ctx, pr)
		return
	}
	// Rung one: stopped-host resume (feature 4).
	for gap > 0 && len(pr.stopped) > 0 {
		if pr.bucket.take(1) == 0 {
			break
		}
		h := pr.stopped[0]
		pr.stopped = pr.stopped[1:]
		if err := b.cloud.Start(ctx, pr.key, h); err != nil {
			b.log.Warn("resume failed", "host", h, "err", err)
			continue
		}
		pr.resuming[h] = true
		b.book.AdoptHost(pr.key, h)
		gap = b.book.Gap(pr.key)
	}
	// Rung two: cold acquisition through the fallback chain (N4).
	if gap > 0 {
		if qty := pr.bucket.take(gap); qty > 0 {
			rung := b.healthyRung(pr)
			if rung < 0 {
				b.rec.Record(recorder.KindBreaker, map[string]any{"pool": pr.key, "state": "all-rungs-open"})
			} else {
				fb := pr.spec.Fallback[rung]
				o, err := b.book.Place(pr.key, qty, orderbook.Attempt{
					InstanceType: fb.InstanceType, Zone: fb.Zone, Lane: pr.key.Lane, Rung: rung,
				}, b.clk.Now().Add(pr.derived.OrderDeadline))
				if err == nil {
					pr.rungOf[o.ID] = rung
					pr.orderPlaced[o.ID] = b.clk.Now()
					if err := b.cloud.PlaceOrder(ctx, o); err != nil {
						_ = b.book.Fail(pr.key, o.ID, err.Error())
						pr.breakers[rung].fail()
					}
				}
			}
		}
	}
	b.assign(ctx, pr)
}

// healthyRung returns the first fallback rung whose breaker allows a try.
func (b *Brain) healthyRung(pr *poolRuntime) int {
	for i, br := range pr.breakers {
		if br.allow() {
			return i
		}
	}
	return -1
}

// assign actuates placement decisions and records time-to-start samples (N1).
func (b *Brain) assign(ctx context.Context, pr *poolRuntime) {
	for _, a := range b.placer.Assign(pr.key) {
		cell, ok := b.cells[pr.key.Cell]
		if !ok {
			continue
		}
		if err := cell.StartStep(ctx, pr.key, a.Host, a.Step); err != nil {
			b.log.Warn("start step failed", "step", a.Step.ID, "host", a.Host, "err", err)
			continue
		}
		meta := b.steps[a.Step.ID]
		if meta != nil && !meta.started {
			meta.started = true
			wait := b.clk.Now().Sub(meta.enqueuedAt)
			b.sloSamples[a.Step.Class] = append(b.sloSamples[a.Step.Class], wait)
			b.rec.Record(recorder.KindSLOSample, map[string]any{
				"step": a.Step.ID, "class": a.Step.Class, "pool": pr.key, "wait_ms": wait.Milliseconds(),
			})
		}
		b.rec.Record(recorder.KindStepState, stepStatePayload{Step: a.Step.ID, State: "started", Pool: pr.key, Host: a.Host})
	}
}

// rotate drains hosts past max age as cohorts through the token bucket —
// never a synchronized purge (cache_torch, F7).
func (b *Brain) rotate(ctx context.Context, pr *poolRuntime) {
	if pr.spec.MaxHostAge == 0 {
		return
	}
	old := b.placer.SelectRotation(pr.key, pr.spec.MaxHostAge.Std())
	if len(old) == 0 {
		return
	}
	// Rotation is cohort-paced: a twentieth of the fleet per tick at most,
	// so hosts that were born together never die together (cache_torch).
	cap := len(b.placer.Hosts(pr.key))/20 + 1
	if len(old) > cap {
		old = old[:cap]
	}
	n := pr.bucket.take(len(old))
	for _, h := range old[:n] {
		b.placer.SetDraining(pr.key, h, true)
		_ = b.taint(ctx, pr.key, h, true)
		b.rec.Record(recorder.KindDrainDecision, map[string]any{"pool": pr.key, "host": h, "why": "rotation"})
	}
}

// dispose settles empty drained hosts: hold warm, stop for resume, or
// terminate — a forecast decision, not a timer (Appendix A.2).
func (b *Brain) dispose(ctx context.Context, pr *poolRuntime) {
	empty := b.placer.DrainedEmpty(pr.key)
	if len(empty) == 0 {
		return
	}
	now := b.clk.Now()
	var nextWave float64
	for _, class := range b.classKeys() {
		k := ledger.Key{Cell: pr.key.Cell, Tier: pr.key.Tier, Arch: pr.key.Arch, Class: class, Lane: pr.key.Lane}
		m, _ := b.ledger.ForecastWindow(k, now, holdHorizon)
		nextWave += m
	}
	for _, h := range empty {
		warmSlots := 0
		for _, wh := range b.placer.Hosts(pr.key) {
			if wh == h || b.placer.Draining(pr.key, wh) {
				continue
			}
			used, slots := b.placer.HostLoad(pr.key, wh)
			warmSlots += slots - used
		}
		switch b.inv.Dispose(pr.key, nextWave, warmSlots) {
		case inventory.HoldWarm:
			b.placer.SetDraining(pr.key, h, false)
			_ = b.taint(ctx, pr.key, h, false)
		case inventory.StopResume:
			if b.destroy(ctx, pr, h, false) {
				pr.stopped = append(pr.stopped, h)
			}
		case inventory.Terminate:
			b.destroy(ctx, pr, h, true)
		}
	}
}

// destroy runs the full N2 path for one empty host: authorize → redeem →
// spend at the provider boundary. Any refusal aborts silently-but-recorded;
// the guard's word is final.
func (b *Brain) destroy(ctx context.Context, pr *poolRuntime, h core.HostID, terminate bool) bool {
	tk, err := b.guard.AuthorizeHostTermination(h)
	if err != nil {
		return false
	}
	receipt, err := b.guard.Redeem(tk)
	if err != nil {
		return false
	}
	if terminate {
		err = b.cloud.Terminate(ctx, pr.key, h, receipt)
	} else {
		err = b.cloud.Stop(ctx, pr.key, h, receipt)
	}
	if err != nil {
		b.log.Warn("destructive call failed", "host", h, "terminate", terminate, "err", err)
		return false
	}
	b.placer.RemoveHost(pr.key, h)
	b.book.HostGone(pr.key, h)
	return true
}

func (b *Brain) taint(ctx context.Context, pool core.PoolKey, h core.HostID, on bool) error {
	cell, ok := b.cells[pool.Cell]
	if !ok {
		return nil
	}
	return cell.Taint(ctx, pool, h, on)
}

// drainingHosts lists hosts currently marked draining, deterministically.
func (b *Brain) drainingHosts(k core.PoolKey) []core.HostID {
	var out []core.HostID
	for _, h := range b.placer.Hosts(k) {
		if b.placer.Draining(k, h) {
			out = append(out, h)
		}
	}
	return out
}

func (b *Brain) poolKeys() []core.PoolKey {
	keys := make([]core.PoolKey, 0, len(b.pools))
	for k := range b.pools {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	return keys
}

// classKeys returns configured classes in deterministic order: float sums
// over classes must not depend on map iteration (I6 — addition is not
// associative, and recorded decision payloads carry these sums).
func (b *Brain) classKeys() []core.QoSClass {
	keys := make([]core.QoSClass, 0, len(b.cfg.Classes))
	for class := range b.cfg.Classes {
		keys = append(keys, class)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

func (b *Brain) cellIDs() []core.CellID {
	ids := make([]core.CellID, 0, len(b.cells))
	for id := range b.cells {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// accrueHostSeconds integrates running host time as the cost proxy.
func (b *Brain) accrueHostSeconds(now time.Time) {
	dt := now.Sub(b.lastTick).Seconds()
	if dt <= 0 {
		return
	}
	for _, k := range b.poolKeys() {
		b.hostSecs[k] += dt * float64(b.book.Running(k))
	}
}

func maxDur(a, d time.Duration) time.Duration {
	if a > d {
		return a
	}
	return d
}

// Report summarizes a run for humans and assertions: p95 time-to-start per
// class, cost proxy in host-hours, and safety counters. The Wind Tunnel and
// the E2E harness both consume it.
type Report struct {
	P95TimeToStart map[core.QoSClass]time.Duration `json:"p95_time_to_start"`
	Samples        map[core.QoSClass]int           `json:"samples"`
	HostHours      map[string]float64              `json:"host_hours"`
	TotalHostHours float64                         `json:"total_host_hours"`
	PendingSteps   int                             `json:"pending_steps"`
	GuardDenials   int                             `json:"guard_outstanding"`
}

// Report computes the run report so far.
func (b *Brain) Report() Report {
	r := Report{
		P95TimeToStart: make(map[core.QoSClass]time.Duration),
		Samples:        make(map[core.QoSClass]int),
		HostHours:      make(map[string]float64),
	}
	for class, samples := range b.sloSamples {
		r.Samples[class] = len(samples)
		r.P95TimeToStart[class] = p95(samples)
	}
	for _, k := range b.poolKeys() {
		hh := b.hostSecs[k] / 3600
		if hh > 0 {
			r.HostHours[k.String()] = hh
		}
		r.TotalHostHours += hh
		r.PendingSteps += b.placer.Pending(k)
	}
	return r
}

// SLOSamples exposes raw per-class waits for scenario assertions (I4).
func (b *Brain) SLOSamples(class core.QoSClass) []time.Duration {
	out := make([]time.Duration, len(b.sloSamples[class]))
	copy(out, b.sloSamples[class])
	return out
}

// Placer exposes placement state to the Wind Tunnel's invariant checkers.
func (b *Brain) Placer() *placer.Placer { return b.placer }

// PoolKeys lists the configured pools deterministically.
func (b *Brain) PoolKeys() []core.PoolKey { return b.poolKeys() }

func p95(samples []time.Duration) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(0.95*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}

// Recover reconciles a fresh brain against the world after a predecessor
// died (I5, brain_kill_midwave): the fleet froze in place, builds kept
// running (N2 static stability), and this brain adopts what exists —
// provider hosts into the order book, cell hosts and their running steps
// into the placer — then resubmits steps the flight recorder shows as
// queued or started but not finished on hosts that no longer run them.
// past may be nil when no recorder history survived.
func (b *Brain) Recover(ctx context.Context, past []recorder.Record) error {
	if snap, ok := b.cloud.(CloudSnapshotter); ok {
		for _, hr := range snap.SnapshotHosts() {
			pr, ok := b.pools[hr.Pool]
			if !ok {
				continue
			}
			if hr.State == core.HostStopped {
				pr.stopped = append(pr.stopped, hr.Host)
				continue
			}
			b.book.AdoptHost(hr.Pool, hr.Host)
		}
	}
	running := make(map[core.StepID]bool)
	for _, cellID := range b.cellIDs() {
		snap, ok := b.cells[cellID].(CellSnapshotter)
		if !ok {
			continue
		}
		for _, ch := range snap.SnapshotCell() {
			pr, ok := b.pools[ch.Pool]
			if !ok {
				continue
			}
			b.placer.AddHost(ch.Pool, ch.Host, pr.spec.SlotsPerHost)
			b.book.AdoptHost(ch.Pool, ch.Host)
			if ch.Tainted {
				b.placer.SetDraining(ch.Pool, ch.Host, true)
			}
			b.placer.RestorePlaced(ch.Pool, ch.Host, ch.Steps, b.clk.Now())
			for _, s := range ch.Steps {
				running[s.ID] = true
				b.steps[s.ID] = &stepMeta{step: s, pool: ch.Pool, enqueuedAt: b.clk.Now(), started: true}
			}
		}
	}
	// Replay the ledger: anything queued/requeued/started that neither
	// finished nor still runs is resubmitted. Arrivals are also fed back
	// into the demand ledger's current slot via Submit's normal path.
	type lastState struct {
		state string
		step  core.Step
	}
	last := make(map[core.StepID]*lastState)
	var order []core.StepID
	for _, rec := range past {
		if rec.Kind != recorder.KindStepState && rec.Kind != recorder.KindDemandArrival {
			continue
		}
		if rec.Kind == recorder.KindDemandArrival {
			var p struct {
				Step core.Step `json:"step"`
			}
			if err := jsonUnmarshal(rec.Payload, &p); err != nil {
				continue
			}
			if _, ok := last[p.Step.ID]; !ok {
				last[p.Step.ID] = &lastState{state: "arrived", step: p.Step}
				order = append(order, p.Step.ID)
			} else {
				last[p.Step.ID].step = p.Step
			}
			continue
		}
		var p stepStatePayload
		if err := jsonUnmarshal(rec.Payload, &p); err != nil {
			continue
		}
		if ls, ok := last[p.Step]; ok {
			ls.state = p.State
		}
	}
	resubmitted := 0
	for _, id := range order {
		ls := last[id]
		switch ls.state {
		case "finished", "failed", "lost":
			continue
		}
		if running[id] {
			continue
		}
		if err := b.Submit(ls.step); err != nil {
			return fmt.Errorf("controller: recovery resubmit %s: %w", id, err)
		}
		resubmitted++
	}
	b.rec.Record(recorder.KindRunMeta, map[string]any{
		"recovered":   true,
		"resubmitted": resubmitted,
	})
	return b.Tick(ctx)
}

func jsonUnmarshal(raw []byte, v any) error { return json.Unmarshal(raw, v) }

// OpenSteps counts steps the brain still tracks (queued or running) — the
// soak_week bounded-state probe.
func (b *Brain) OpenSteps() int { return len(b.steps) }
