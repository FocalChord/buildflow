// Package recorder implements the flight recorder (feature 12, N5): an
// append-only, versioned ledger of every decision the controller makes —
// inputs, forecast, chosen action, alternatives — written as JSON lines.
//
// The format is deliberately dual-use (feature 13): it is both the audit log
// of a live run and the input format for Wind Tunnel replay, so record and
// replay stay symmetric by construction. Determinism (I6) is checked by
// hashing the byte stream: two runs of the same seed must produce identical
// recorder bytes.
package recorder

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"sync"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
)

// SchemaVersion identifies the on-disk record schema. It changes only with a
// major version bump of the recorder format (see docs/compatibility.md).
const SchemaVersion = "buildflow.flight/v1"

// Record kinds. The set is append-only across minor versions: readers must
// ignore kinds they do not know.
const (
	KindDemandArrival   = "demand.arrival"   // a step arrived (also the replay input)
	KindDemandForecast  = "demand.forecast"  // ledger snapshot used for a decision
	KindStepState       = "step.state"       // step lifecycle transition
	KindDecision        = "decision.scale"   // controller decision with alternatives
	KindOrderPlaced     = "order.placed"     // capacity order handed to a provider
	KindOrderFill       = "order.fill"       // full or partial fill observed
	KindOrderCancelled  = "order.cancelled"  // order cancelled (shrinks the ask)
	KindOrderFailed     = "order.failed"     // provider rejected or ICE'd the order
	KindHostState       = "host.state"       // host lifecycle transition
	KindDrainDecision   = "decision.drain"   // drain cohort selection
	KindBreaker         = "breaker.state"    // circuit breaker transition
	KindGuardDenial     = "guard.denial"     // N2 guard refused a termination
	KindSLOSample       = "slo.sample"       // time-to-start observation
	KindInvariantBreach = "invariant.breach" // written by checkers, never in healthy runs
	KindRunMeta         = "run.meta"         // seed, config hash, versions
	KindShadowIntent    = "shadow.intent"    // action shadow mode would have taken (N5)
	KindShadowObserved  = "shadow.observed"  // what the incumbent/world actually did
)

// Record is one line of the flight ledger.
type Record struct {
	// V is the schema version, constant per file.
	V string `json:"v"`
	// Seq is a per-recorder monotonic sequence number starting at 1.
	Seq uint64 `json:"seq"`
	// TS is the clock instant of the record (virtual time in simulation).
	TS time.Time `json:"ts"`
	// Kind is one of the Kind* constants.
	Kind string `json:"kind"`
	// Payload is the kind-specific body.
	Payload json.RawMessage `json:"payload"`
}

// Recorder is the write port handed to every component that must explain
// itself (N5). Implementations must preserve call order.
type Recorder interface {
	// Record appends one entry. payload must marshal deterministically
	// (structs, or maps — encoding/json sorts map keys).
	Record(kind string, payload any)
}

// Nop discards all records; used where recording is genuinely irrelevant.
type Nop struct{}

// Record implements Recorder by discarding the entry.
func (Nop) Record(string, any) {}

// Stream writes records to an io.Writer as JSON lines while maintaining a
// running SHA-256 of the bytes written. It is safe for concurrent use: the
// ingest path acknowledges arrivals by recording them durably (I5), so
// writers outside the control loop exist by design.
type Stream struct {
	mu  sync.Mutex
	clk clock.Clock
	w   *bufio.Writer
	h   hash.Hash
	seq uint64
	err error
}

// NewStream returns a Stream recording on clk time into w.
func NewStream(clk clock.Clock, w io.Writer) *Stream {
	return &Stream{clk: clk, w: bufio.NewWriter(w), h: sha256.New()}
}

// Record implements Recorder.
func (s *Stream) Record(kind string, payload any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return
	}
	body, err := json.Marshal(payload)
	if err != nil {
		s.err = fmt.Errorf("recorder: marshal %s payload: %w", kind, err)
		return
	}
	s.seq++
	rec := Record{V: SchemaVersion, Seq: s.seq, TS: s.clk.Now().UTC(), Kind: kind, Payload: body}
	line, err := json.Marshal(rec)
	if err != nil {
		s.err = fmt.Errorf("recorder: marshal record: %w", err)
		return
	}
	line = append(line, '\n')
	if _, err := s.w.Write(line); err != nil {
		s.err = fmt.Errorf("recorder: write: %w", err)
		return
	}
	_, _ = s.h.Write(line) // sha256 never errors
}

// Flush drains buffered output and returns the first error encountered by
// any prior operation.
func (s *Stream) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	return s.w.Flush()
}

// Hash returns the hex SHA-256 of all bytes recorded so far. Two runs with
// the same seed must return equal hashes (I6).
func (s *Stream) Hash() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return hex.EncodeToString(s.h.Sum(nil))
}

// Seq returns the number of records written.
func (s *Stream) Seq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
}
