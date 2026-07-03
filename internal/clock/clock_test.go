package clock_test

import (
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
)

func TestVirtualAdvanceAndSet(t *testing.T) {
	start := time.Date(2026, 3, 2, 8, 55, 0, 0, time.UTC)
	v := clock.NewVirtual(start)
	if !v.Now().Equal(start) {
		t.Fatalf("Now() = %v, want %v", v.Now(), start)
	}
	v.Advance(90 * time.Second)
	if want := start.Add(90 * time.Second); !v.Now().Equal(want) {
		t.Fatalf("after Advance, Now() = %v, want %v", v.Now(), want)
	}
	v.Set(start.Add(10 * time.Minute))
	if want := start.Add(10 * time.Minute); !v.Now().Equal(want) {
		t.Fatalf("after Set, Now() = %v, want %v", v.Now(), want)
	}
}

func TestVirtualRefusesBackwardTime(t *testing.T) {
	v := clock.NewVirtual(time.Unix(1000, 0))

	assertPanics(t, "negative advance", func() { v.Advance(-time.Second) })
	assertPanics(t, "backward set", func() { v.Set(time.Unix(999, 0)) })
}

func TestSystemTracksWallClock(t *testing.T) {
	before := time.Now()
	got := clock.System{}.Now()
	after := time.Now()
	if got.Before(before) || got.After(after) {
		t.Fatalf("System.Now() = %v outside [%v, %v]", got, before, after)
	}
}

func assertPanics(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s: expected panic, got none", name)
		}
	}()
	fn()
}
