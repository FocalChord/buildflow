// Package engine is the discrete-event heart of the Wind Tunnel (N9,
// feature 13). It advances a virtual clock through a totally ordered event
// queue, single-threaded by design: same seed, same schedule, same run,
// byte for byte. 72 fleet-hours execute in seconds of wall clock because
// time between events costs nothing.
package engine

import (
	"container/heap"
	"fmt"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
)

// Engine owns virtual time, the event queue, and the seeded randomness tree.
// It is not safe for concurrent use; determinism (I6) requires that exactly
// one goroutine drives it.
type Engine struct {
	clk     *clock.Virtual
	queue   eventQueue
	seq     uint64
	seed    uint64
	streams map[string]*Rand
	stopped bool
}

// New returns an Engine whose clock starts at start and whose randomness
// derives entirely from seed.
func New(start time.Time, seed uint64) *Engine {
	return &Engine{
		clk:     clock.NewVirtual(start),
		seed:    seed,
		streams: make(map[string]*Rand),
	}
}

// Clock exposes the engine's virtual clock as the Clock port consumed by
// control logic.
func (e *Engine) Clock() clock.Clock { return e.clk }

// Now is shorthand for Clock().Now().
func (e *Engine) Now() time.Time { return e.clk.Now() }

// Seed returns the run seed, so reports and the flight recorder can cite it.
func (e *Engine) Seed() uint64 { return e.seed }

// Rand returns the named deterministic random stream, creating it on first
// use. Distinct names yield independent streams derived from (seed, name), so
// adding a consumer never perturbs the draws seen by existing consumers —
// the property that keeps scenario diffs reviewable.
func (e *Engine) Rand(name string) *Rand {
	if s, ok := e.streams[name]; ok {
		return s
	}
	s := newRand(e.seed, name)
	e.streams[name] = s
	return s
}

// Schedule enqueues fn to run at instant at. Events at equal instants run in
// insertion order (I6: deterministic event ordering). Scheduling into the
// past panics: it is always a logic bug, never a condition to tolerate.
func (e *Engine) Schedule(at time.Time, name string, fn func()) {
	if at.Before(e.clk.Now()) {
		panic(fmt.Sprintf("engine: event %q scheduled at %s, before now %s", name, at, e.clk.Now()))
	}
	e.seq++
	heap.Push(&e.queue, &event{at: at, seq: e.seq, name: name, fn: fn})
}

// ScheduleAfter enqueues fn to run d from now.
func (e *Engine) ScheduleAfter(d time.Duration, name string, fn func()) {
	e.Schedule(e.clk.Now().Add(d), name, fn)
}

// Every schedules fn at fixed intervals starting at now+interval, until the
// returned cancel function is called or the run ends.
func (e *Engine) Every(interval time.Duration, name string, fn func()) (cancel func()) {
	active := true
	var tick func()
	tick = func() {
		if !active {
			return
		}
		fn()
		if active && !e.stopped {
			e.ScheduleAfter(interval, name, tick)
		}
	}
	e.ScheduleAfter(interval, name, tick)
	return func() { active = false }
}

// Stop ends the run after the currently executing event returns.
func (e *Engine) Stop() { e.stopped = true }

// Run executes events in order until the queue is empty, the clock would pass
// until, or Stop is called. Events scheduled exactly at until still run.
// It returns the number of events executed.
func (e *Engine) Run(until time.Time) int {
	executed := 0
	for e.queue.Len() > 0 && !e.stopped {
		next := e.queue.peek()
		if next.at.After(until) {
			break
		}
		heap.Pop(&e.queue)
		e.clk.Set(next.at)
		next.fn()
		executed++
	}
	if !e.stopped && e.clk.Now().Before(until) {
		e.clk.Set(until)
	}
	return executed
}

// Len reports the number of pending events.
func (e *Engine) Len() int { return e.queue.Len() }

type event struct {
	at   time.Time
	seq  uint64
	name string
	fn   func()
}

// eventQueue is a min-heap ordered by (at, seq).
type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if !q[i].at.Equal(q[j].at) {
		return q[i].at.Before(q[j].at)
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }

// Push implements heap.Interface.
func (q *eventQueue) Push(x any) { *q = append(*q, x.(*event)) }

// Pop implements heap.Interface.
func (q *eventQueue) Pop() any {
	old := *q
	n := len(old)
	ev := old[n-1]
	old[n-1] = nil
	*q = old[:n-1]
	return ev
}

func (q eventQueue) peek() *event { return q[0] }
