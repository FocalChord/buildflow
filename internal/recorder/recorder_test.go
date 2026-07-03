package recorder_test

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/recorder"
	"github.com/buildflow-dev/buildflow/internal/sim/engine"
)

var t0 = time.Date(2026, 3, 2, 8, 55, 0, 0, time.UTC)

type decision struct {
	Pool   string `json:"pool"`
	Target int    `json:"target"`
	Why    string `json:"why"`
}

func TestRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	clk := clock.NewVirtual(t0)
	s := recorder.NewStream(clk, &buf)

	s.Record(recorder.KindRunMeta, map[string]any{"seed": 42})
	clk.Advance(30 * time.Second)
	s.Record(recorder.KindDecision, decision{Pool: "4x/arm64", Target: 12, Why: "forecast"})
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	recs, err := recorder.NewReader(&buf).All()
	if err != nil {
		t.Fatalf("All: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records, want 2", len(recs))
	}
	if recs[0].V != recorder.SchemaVersion || recs[0].Seq != 1 || recs[0].Kind != recorder.KindRunMeta {
		t.Fatalf("record 0 header wrong: %+v", recs[0])
	}
	if !recs[1].TS.Equal(t0.Add(30 * time.Second)) {
		t.Fatalf("record 1 ts = %v, want clock time %v", recs[1].TS, t0.Add(30*time.Second))
	}
	if !strings.Contains(string(recs[1].Payload), `"target":12`) {
		t.Fatalf("payload lost: %s", recs[1].Payload)
	}
}

// TestDeterminismDoubleRun is the I6 kernel gate: an identical seeded
// simulation recorded twice must produce byte-identical recorder output,
// and a different seed must not.
func TestDeterminismDoubleRun(t *testing.T) {
	run := func(seed uint64) (string, []byte) {
		var buf bytes.Buffer
		e := engine.New(t0, seed)
		s := recorder.NewStream(e.Clock(), &buf)
		arrivals := e.Rand("workload")
		next := func() time.Duration {
			return time.Duration(arrivals.ExpDuration(float64(2 * time.Second)))
		}
		var schedule func()
		n := 0
		schedule = func() {
			n++
			s.Record(recorder.KindDemandArrival, map[string]any{
				"step": n, "tier": []int{1, 2, 4, 8}[arrivals.IntN(4)],
			})
			if n < 500 {
				e.ScheduleAfter(next(), "arrival", schedule)
			}
		}
		e.ScheduleAfter(next(), "arrival", schedule)
		e.Run(t0.Add(2 * time.Hour))
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		return s.Hash(), buf.Bytes()
	}

	h1, b1 := run(42)
	h2, b2 := run(42)
	h3, _ := run(43)
	if h1 != h2 || !bytes.Equal(b1, b2) {
		t.Fatalf("I6 violated: same seed produced different recorder bytes\nrun1 %s\nrun2 %s", h1, h2)
	}
	if h1 == h3 {
		t.Fatal("different seeds produced identical output; RNG not wired to seed")
	}
}

func TestReaderRejectsUnknownSchema(t *testing.T) {
	in := `{"v":"buildflow.flight/v9","seq":1,"ts":"2026-03-02T08:55:00Z","kind":"x","payload":{}}`
	_, err := recorder.NewReader(strings.NewReader(in)).All()
	if !errors.Is(err, recorder.ErrSchema) {
		t.Fatalf("err = %v, want ErrSchema", err)
	}
}

func TestReaderSkipsBlankLines(t *testing.T) {
	var buf bytes.Buffer
	s := recorder.NewStream(clock.NewVirtual(t0), &buf)
	s.Record(recorder.KindSLOSample, map[string]any{"ms": 1200})
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	buf.WriteString("\n\n")
	r := recorder.NewReader(&buf)
	if _, err := r.Next(); err != nil {
		t.Fatalf("Next: %v", err)
	}
	if _, err := r.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("want EOF after blank lines, got %v", err)
	}
}

func TestStreamSurfacesWriteErrors(t *testing.T) {
	s := recorder.NewStream(clock.NewVirtual(t0), failWriter{})
	for range 100000 { // exceed any buffering so the write error must surface
		s.Record(recorder.KindSLOSample, map[string]any{"ms": 1})
	}
	if err := s.Flush(); err == nil {
		t.Fatal("Flush must surface underlying write errors")
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("disk gone") }
