// Package ledger implements the Demand Ledger & Forecaster (feature 1, F1):
// a time-indexed forecast of step arrivals per (cell × tier × arch × class),
// assembled from the four horizons of §4.2 — learned weekly seasonality,
// the cron calendar, in-flight pipeline-DAG lookahead, and leading
// indicators (webhooks, merge-queue plans). The forecast positions
// inventory; the reactive loop corrects residuals (F1: react only to
// forecast error).
package ledger

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// Key identifies one demand stream. Demand is measured at the step level
// (Appendix A.1: never summed pod requests). Lane is the purchase lane the
// step was routed to, so pool-level forecasts fall straight out of the
// ledger (F8: routing and scaling are one decision).
type Key struct {
	Cell  core.CellID   `json:"cell"`
	Tier  core.Tier     `json:"tier"`
	Arch  core.Arch     `json:"arch"`
	Class core.QoSClass `json:"class"`
	Lane  core.Lane     `json:"lane"`
}

// String renders a stable stream name for records and metrics.
func (k Key) String() string {
	return fmt.Sprintf("%s/%s/%s/%s/%s", k.Cell, k.Tier, k.Arch, k.Class, k.Lane)
}

// KeyOf derives the demand key for a step routed to the given lane in a cell.
func KeyOf(cell core.CellID, s core.Step, lane core.Lane) Key {
	return Key{Cell: cell, Tier: s.Tier, Arch: s.Arch, Class: s.Class, Lane: lane}
}

// SlotDuration is the seasonal model's resolution: 5-minute slots give the
// forecaster cron-scale precision with a bounded table (2016 slots/week).
const SlotDuration = 5 * time.Minute

// slotsPerWeek is the seasonal table size.
const slotsPerWeek = int(7 * 24 * time.Hour / SlotDuration)

// alpha is the cross-week EWMA weight: history converges in a few weeks but
// a regime change (new mega-tenant) is absorbed in one or two.
const alpha = 0.3

// Impulse is a one-shot expected arrival: a cron fire, a DAG-lookahead step,
// a webhook, or a merge-queue speculation plan (§4.2 horizons b–d).
type Impulse struct {
	At    time.Time `json:"at"`
	Key   Key       `json:"key"`
	Count float64   `json:"count"`
	// Source labels the horizon: "cron", "dag", "webhook", "mergequeue".
	Source string `json:"source"`
}

// Bucket is one slot of a forecast series.
type Bucket struct {
	Start time.Time `json:"start"`
	// Mean is expected arrivals in the slot; Std its standard deviation
	// (seasonal variance plus zero variance for committed impulses).
	Mean float64 `json:"mean"`
	Std  float64 `json:"std"`
}

type keyState struct {
	mean   []float64
	m2     []float64 // EWMA of squared counts, for variance
	seeded []bool
	cur    float64 // arrivals accumulated in the current slot
}

type cronEntry struct {
	schedule cron.Schedule
	key      Key
	count    float64
	spec     string
}

// Ledger is the demand ledger. Not safe for concurrent use: it is owned by
// the ingest/control loop (I6).
type Ledger struct {
	clk  clock.Clock
	rec  recorder.Recorder
	keys map[Key]*keyState
	// impulses per key, kept sorted by time.
	impulses map[Key][]Impulse
	crons    []cronEntry
	slotOpen time.Time
}

// New returns an empty ledger on clk, recording arrivals to rec.
func New(clk clock.Clock, rec recorder.Recorder) *Ledger {
	l := &Ledger{
		clk:      clk,
		rec:      rec,
		keys:     make(map[Key]*keyState),
		impulses: make(map[Key][]Impulse),
	}
	l.slotOpen = l.slotStart(clk.Now())
	return l
}

func (l *Ledger) slotStart(t time.Time) time.Time {
	return t.UTC().Truncate(SlotDuration)
}

// slotOfWeek maps an instant to its seasonal table index.
func slotOfWeek(t time.Time) int {
	t = t.UTC()
	// Monday 00:00 is slot 0; Go's Weekday starts at Sunday.
	day := (int(t.Weekday()) + 6) % 7
	sinceMidnight := t.Sub(t.Truncate(24 * time.Hour))
	return (day*int(24*time.Hour/SlotDuration) + int(sinceMidnight/SlotDuration)) % slotsPerWeek
}

func (l *Ledger) state(k Key) *keyState {
	s, ok := l.keys[k]
	if !ok {
		s = &keyState{
			mean:   make([]float64, slotsPerWeek),
			m2:     make([]float64, slotsPerWeek),
			seeded: make([]bool, slotsPerWeek),
		}
		l.keys[k] = s
	}
	return s
}

// Tick folds any completed slots into the seasonal model and prunes expired
// impulses. The control loop calls it every tick; it is idempotent within a
// slot.
func (l *Ledger) Tick() {
	now := l.slotStart(l.clk.Now())
	for l.slotOpen.Before(now) {
		idx := slotOfWeek(l.slotOpen)
		for _, s := range l.keys {
			s.fold(idx)
		}
		l.slotOpen = l.slotOpen.Add(SlotDuration)
	}
	cutoff := l.clk.Now().Add(-SlotDuration)
	for k, imps := range l.impulses {
		trimmed := imps[:0]
		for _, im := range imps {
			if im.At.After(cutoff) {
				trimmed = append(trimmed, im)
			}
		}
		if len(trimmed) == 0 {
			delete(l.impulses, k)
			continue
		}
		l.impulses[k] = trimmed
	}
}

func (s *keyState) fold(idx int) {
	x := s.cur
	s.cur = 0
	if !s.seeded[idx] {
		s.mean[idx] = x
		s.m2[idx] = x * x
		s.seeded[idx] = true
		return
	}
	s.mean[idx] = alpha*x + (1-alpha)*s.mean[idx]
	s.m2[idx] = alpha*x*x + (1-alpha)*s.m2[idx]
}

type arrivalPayload struct {
	Step core.Step `json:"step"`
	Key  string    `json:"key"`
}

// Observe records a step arrival under its routed demand key: it trains the
// seasonal baseline and writes the demand.arrival flight record that doubles
// as the replay trace format (feature 12/13).
func (l *Ledger) Observe(k Key, s core.Step) {
	l.Tick()
	l.state(k).cur++
	l.rec.Record(recorder.KindDemandArrival, arrivalPayload{Step: s, Key: k.String()})
}

// RegisterImpulse adds a one-shot expected arrival (horizons c and d:
// DAG lookahead, webhooks, merge-queue plans).
func (l *Ledger) RegisterImpulse(im Impulse) {
	l.impulses[im.Key] = append(l.impulses[im.Key], im)
	imps := l.impulses[im.Key]
	sort.SliceStable(imps, func(i, j int) bool { return imps[i].At.Before(imps[j].At) })
}

// RegisterCron adds a recurring known-demand entry (horizon b: the cron
// calendar is literally a schedule of future demand). spec is a standard
// 5-field cron expression evaluated in UTC.
func (l *Ledger) RegisterCron(spec string, k Key, count float64) error {
	sched, err := cron.ParseStandard(spec)
	if err != nil {
		return fmt.Errorf("ledger: cron spec %q: %w", spec, err)
	}
	l.crons = append(l.crons, cronEntry{schedule: sched, key: k, count: count, spec: spec})
	return nil
}

// SeasonalMean returns the learned baseline arrival rate for k's slot at t.
func (l *Ledger) SeasonalMean(k Key, t time.Time) float64 {
	s, ok := l.keys[k]
	if !ok {
		return 0
	}
	return s.mean[slotOfWeek(t)]
}

// Forecast returns per-slot expected arrivals for k over [from, from+horizon),
// combining all four horizons: seasonal baseline, cron calendar, and
// registered impulses (DAG lookahead + leading indicators).
func (l *Ledger) Forecast(k Key, from time.Time, horizon time.Duration) []Bucket {
	n := int(horizon / SlotDuration)
	if n <= 0 {
		return nil
	}
	buckets := make([]Bucket, n)
	start := l.slotStart(from)
	s := l.keys[k]
	for i := range buckets {
		bStart := start.Add(time.Duration(i) * SlotDuration)
		var mean, variance float64
		if s != nil {
			idx := slotOfWeek(bStart)
			mean = s.mean[idx]
			variance = s.m2[idx] - s.mean[idx]*s.mean[idx]
			if variance < 0 {
				variance = 0
			}
		}
		buckets[i] = Bucket{Start: bStart, Mean: mean, Std: math.Sqrt(variance)}
	}
	// Cron fires are committed demand: they add mean with no variance.
	end := start.Add(time.Duration(n) * SlotDuration)
	for _, ce := range l.crons {
		if ce.key != k {
			continue
		}
		for t := ce.schedule.Next(start.Add(-time.Second)); t.Before(end); t = ce.schedule.Next(t) {
			if !t.Before(start) {
				buckets[int(t.Sub(start)/SlotDuration)].Mean += ce.count
			}
		}
	}
	for _, im := range l.impulses[k] {
		if !im.At.Before(start) && im.At.Before(end) {
			buckets[int(im.At.Sub(start)/SlotDuration)].Mean += im.Count
		}
	}
	return buckets
}

// ForecastWindow aggregates the forecast over a lead-time window into a
// single (mean, std) demand distribution — the newsvendor input (F3). Slot
// variances add under the independence approximation.
func (l *Ledger) ForecastWindow(k Key, from time.Time, horizon time.Duration) (mean, std float64) {
	var variance float64
	for _, b := range l.Forecast(k, from, horizon) {
		mean += b.Mean
		variance += b.Std * b.Std
	}
	return mean, math.Sqrt(variance)
}

// Keys returns every demand key the ledger has seen, in deterministic order.
func (l *Ledger) Keys() []Key {
	out := make([]Key, 0, len(l.keys))
	for k := range l.keys {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}
