package ledger_test

import (
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/ledger"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// Monday 2026-03-02 00:00 UTC.
var monday = time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)

var key = ledger.Key{Cell: "cell-a", Tier: core.Tier1x, Arch: core.ArchAMD64, Class: core.ClassInteractive, Lane: core.LaneOnDemand}

func step() core.Step {
	return core.Step{ID: "s", Tier: core.Tier1x, Arch: core.ArchAMD64, Class: core.ClassInteractive}
}

// trainWeeks replays `perSlot` arrivals into the 08:55 slot every Monday for
// n weeks, returning the ledger positioned at the following Monday 00:00.
func trainWeeks(t *testing.T, n int, perSlot int) (*ledger.Ledger, *clock.Virtual) {
	t.Helper()
	clk := clock.NewVirtual(monday)
	l := ledger.New(clk, recorder.Nop{})
	for range n {
		clk.Set(clk.Now().Truncate(24 * time.Hour).Add(8*time.Hour + 55*time.Minute))
		for range perSlot {
			l.Observe(key, step())
		}
		// Jump to next Monday 00:00.
		clk.Set(clk.Now().Truncate(24 * time.Hour).Add(7 * 24 * time.Hour))
		l.Tick()
	}
	return l, clk
}

func TestSeasonalBaselineLearnsWeeklyPattern(t *testing.T) {
	l, clk := trainWeeks(t, 3, 100)
	// Forecast next Monday 08:55: the trained slot must stand out.
	at := clk.Now().Add(8*time.Hour + 55*time.Minute)
	if got := l.SeasonalMean(key, at); got < 60 {
		t.Fatalf("seasonal mean at trained slot = %v, want ≥ 60 after 3 weeks of 100", got)
	}
	if got := l.SeasonalMean(key, at.Add(-2*time.Hour)); got != 0 {
		t.Fatalf("seasonal mean at quiet slot = %v, want 0", got)
	}
}

func TestForecastCombinesSeasonalAndImpulses(t *testing.T) {
	l, clk := trainWeeks(t, 2, 50)
	from := clk.Now().Add(8 * time.Hour) // Monday 08:00
	// DAG lookahead: 30 steps expected at 08:20.
	l.RegisterImpulse(ledger.Impulse{At: from.Add(20 * time.Minute), Key: key, Count: 30, Source: "dag"})

	buckets := l.Forecast(key, from, 2*time.Hour)
	if len(buckets) != 24 {
		t.Fatalf("got %d buckets, want 24", len(buckets))
	}
	// Bucket at 08:20 carries the impulse.
	if got := buckets[4].Mean; got < 30 {
		t.Fatalf("impulse bucket mean = %v, want ≥ 30", got)
	}
	// Bucket at 08:55 carries the seasonal wave.
	if got := buckets[11].Mean; got < 30 {
		t.Fatalf("seasonal bucket mean = %v, want ≥ 30 (2 weeks of 50)", got)
	}
	// A quiet bucket carries neither.
	if got := buckets[0].Mean; got != 0 {
		t.Fatalf("quiet bucket mean = %v, want 0", got)
	}
}

func TestCronCalendarIsCommittedDemand(t *testing.T) {
	clk := clock.NewVirtual(monday)
	l := ledger.New(clk, recorder.Nop{})
	if err := l.RegisterCron("58 8 * * *", key, 40); err != nil {
		t.Fatal(err)
	}
	buckets := l.Forecast(key, monday.Add(8*time.Hour), 2*time.Hour)
	// 08:58 falls in the 08:55 slot: index 11.
	if got := buckets[11].Mean; got != 40 {
		t.Fatalf("cron bucket mean = %v, want 40", got)
	}
	if got := buckets[11].Std; got != 0 {
		t.Fatalf("cron bucket std = %v, want 0 (committed demand has no variance)", got)
	}
	if err := l.RegisterCron("not a cron", key, 1); err == nil {
		t.Fatal("invalid cron spec must error")
	}
}

func TestImpulsesPruneAfterPassing(t *testing.T) {
	clk := clock.NewVirtual(monday)
	l := ledger.New(clk, recorder.Nop{})
	l.RegisterImpulse(ledger.Impulse{At: monday.Add(10 * time.Minute), Key: key, Count: 5, Source: "webhook"})
	clk.Advance(30 * time.Minute)
	l.Tick()
	if got := l.Forecast(key, monday, time.Hour)[2].Mean; got != 0 {
		t.Fatalf("expired impulse still forecast: %v", got)
	}
}

func TestForecastWindowAggregates(t *testing.T) {
	clk := clock.NewVirtual(monday)
	l := ledger.New(clk, recorder.Nop{})
	if err := l.RegisterCron("0 9 * * 1", key, 10); err != nil {
		t.Fatal(err)
	}
	l.RegisterImpulse(ledger.Impulse{At: monday.Add(9*time.Hour + 30*time.Minute), Key: key, Count: 7, Source: "dag"})
	mean, std := l.ForecastWindow(key, monday.Add(8*time.Hour+30*time.Minute), 90*time.Minute)
	if mean != 17 {
		t.Fatalf("window mean = %v, want 17 (cron 10 + impulse 7)", mean)
	}
	if std != 0 {
		t.Fatalf("window std = %v, want 0 with no seasonal history", std)
	}
}

func TestArrivalsAreFlightRecorded(t *testing.T) {
	clk := clock.NewVirtual(monday)
	var sink recordSink
	l := ledger.New(clk, &sink)
	l.Observe(key, step())
	if len(sink.kinds) != 1 || sink.kinds[0] != recorder.KindDemandArrival {
		t.Fatalf("kinds = %v, want one demand.arrival (replay trace format)", sink.kinds)
	}
}

func TestKeysDeterministicOrder(t *testing.T) {
	clk := clock.NewVirtual(monday)
	l := ledger.New(clk, recorder.Nop{})
	s := step()
	l.Observe(ledger.Key{Cell: "cell-b", Tier: core.Tier1x, Arch: core.ArchAMD64, Class: core.ClassInteractive, Lane: core.LaneOnDemand}, s)
	l.Observe(key, s)
	keys := l.Keys()
	if len(keys) != 2 || keys[0].Cell != "cell-a" {
		t.Fatalf("keys = %v, want sorted deterministic order", keys)
	}
}

type recordSink struct{ kinds []string }

func (r *recordSink) Record(kind string, _ any) { r.kinds = append(r.kinds, kind) }
