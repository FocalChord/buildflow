package engine_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/sim/engine"
)

var t0 = time.Date(2026, 3, 2, 8, 0, 0, 0, time.UTC)

func TestEventsRunInTimeOrder(t *testing.T) {
	e := engine.New(t0, 1)
	var got []string
	e.Schedule(t0.Add(3*time.Second), "c", func() { got = append(got, "c") })
	e.Schedule(t0.Add(1*time.Second), "a", func() { got = append(got, "a") })
	e.Schedule(t0.Add(2*time.Second), "b", func() { got = append(got, "b") })
	if n := e.Run(t0.Add(time.Minute)); n != 3 {
		t.Fatalf("Run executed %d events, want 3", n)
	}
	if want := "abc"; join(got) != want {
		t.Fatalf("order = %q, want %q", join(got), want)
	}
}

func TestSimultaneousEventsRunInInsertionOrder(t *testing.T) {
	e := engine.New(t0, 1)
	at := t0.Add(time.Second)
	var got []string
	for i := range 100 {
		name := fmt.Sprintf("%03d", i)
		e.Schedule(at, name, func() { got = append(got, name) })
	}
	e.Run(t0.Add(time.Minute))
	for i, name := range got {
		if want := fmt.Sprintf("%03d", i); name != want {
			t.Fatalf("event %d = %q, want %q (I6: same-instant order must be insertion order)", i, name, want)
		}
	}
}

func TestClockAdvancesToEventTime(t *testing.T) {
	e := engine.New(t0, 1)
	var seen time.Time
	e.Schedule(t0.Add(42*time.Second), "probe", func() { seen = e.Now() })
	e.Run(t0.Add(time.Hour))
	if want := t0.Add(42 * time.Second); !seen.Equal(want) {
		t.Fatalf("clock during event = %v, want %v", seen, want)
	}
	// After the queue drains, the clock lands exactly on the horizon.
	if want := t0.Add(time.Hour); !e.Now().Equal(want) {
		t.Fatalf("clock after run = %v, want %v", e.Now(), want)
	}
}

func TestRunHorizonExcludesLaterEvents(t *testing.T) {
	e := engine.New(t0, 1)
	ran := make(map[string]bool)
	e.Schedule(t0.Add(time.Second), "in", func() { ran["in"] = true })
	e.Schedule(t0.Add(time.Hour), "out", func() { ran["out"] = true })
	e.Run(t0.Add(time.Minute))
	if !ran["in"] || ran["out"] {
		t.Fatalf("ran = %v, want in-horizon only", ran)
	}
	if e.Len() != 1 {
		t.Fatalf("pending events = %d, want 1", e.Len())
	}
}

func TestEveryTicksUntilCancelled(t *testing.T) {
	e := engine.New(t0, 1)
	ticks := 0
	var cancel func()
	cancel = e.Every(10*time.Second, "tick", func() {
		ticks++
		if ticks == 5 {
			cancel()
		}
	})
	e.Run(t0.Add(time.Hour))
	if ticks != 5 {
		t.Fatalf("ticks = %d, want 5 (cancel must stop the series)", ticks)
	}
}

func TestSchedulingIntoPastPanics(t *testing.T) {
	e := engine.New(t0, 1)
	defer func() {
		if recover() == nil {
			t.Fatal("scheduling into the past must panic")
		}
	}()
	e.Schedule(t0.Add(-time.Second), "bad", func() {})
}

func TestStopHaltsRun(t *testing.T) {
	e := engine.New(t0, 1)
	ran := 0
	e.Schedule(t0.Add(1*time.Second), "a", func() { ran++; e.Stop() })
	e.Schedule(t0.Add(2*time.Second), "b", func() { ran++ })
	e.Run(t0.Add(time.Minute))
	if ran != 1 {
		t.Fatalf("ran %d events after Stop, want 1", ran)
	}
}

// TestRandStreamsAreIndependent locks in the property that adding a new
// stream consumer cannot perturb existing streams (I6).
func TestRandStreamsAreIndependent(t *testing.T) {
	e1 := engine.New(t0, 42)
	a1 := draws(e1.Rand("cloud"), 8)

	e2 := engine.New(t0, 42)
	_ = e2.Rand("workload").Uint64() // extra consumer, different stream
	a2 := draws(e2.Rand("cloud"), 8)

	if a1 != a2 {
		t.Fatalf("stream %q perturbed by unrelated stream: %v vs %v", "cloud", a1, a2)
	}
}

func TestRandSameSeedSameDraws(t *testing.T) {
	a := draws(engine.New(t0, 7).Rand("x"), 16)
	b := draws(engine.New(t0, 7).Rand("x"), 16)
	c := draws(engine.New(t0, 8).Rand("x"), 16)
	if a != b {
		t.Fatal("same seed must give identical draws")
	}
	if a == c {
		t.Fatal("different seeds gave identical draws")
	}
}

func TestRandMemoized(t *testing.T) {
	e := engine.New(t0, 7)
	a, b := e.Rand("s"), e.Rand("s")
	if a != b {
		t.Fatal("Rand must return the same stream instance per name")
	}
}

func draws(r *engine.Rand, n int) string {
	s := ""
	for range n {
		s += fmt.Sprintf("%x,", r.Uint64())
	}
	return s
}

func join(ss []string) string {
	out := ""
	for _, s := range ss {
		out += s
	}
	return out
}
