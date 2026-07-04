// Package shadow implements shadow mode (N5, design §4.8's promotion
// ladder: simulator → shadow → canary → fleet). The real brain runs
// against the live cluster and live demand — real informers, real
// forecasts, real placement and drain decisions — but every actuation
// port is a decorator that records the intent to the flight ledger and
// touches nothing. Alongside its own would-be actions, shadow mode
// observes what the incumbent autoscaler (e.g. Escalator) actually does
// (taints, untaints, node deletions), so one ledger carries both actors
// and `buildflow shadow analyze` can compare them decision for decision.
//
// The model tracks reality, not its own counterfactuals: a host the brain
// "terminated" is re-adopted as soon as the informer re-reports it, so a
// persistent surplus shows up as a persistent stream of (deduplicated)
// drain intents — "Buildflow still wants 15 fewer nodes" — rather than a
// silently diverging imaginary fleet.
package shadow

import (
	"fmt"
	"sync"
	"time"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// dedupInterval bounds ledger growth: an identical intent (same action,
// same target) repeats at most once per interval, with a repeat count on
// the next emission.
const dedupInterval = 5 * time.Minute

// IntentLog writes shadow.intent records with per-target deduplication.
// Safe for concurrent use (informer callbacks and the control loop both
// reach it).
type IntentLog struct {
	clk clock.Clock
	rec recorder.Recorder

	mu       sync.Mutex
	lastSeen map[string]time.Time
	repeats  map[string]int
}

// NewIntentLog returns an IntentLog on clk writing to rec.
func NewIntentLog(clk clock.Clock, rec recorder.Recorder) *IntentLog {
	return &IntentLog{clk: clk, rec: rec, lastSeen: make(map[string]time.Time), repeats: make(map[string]int)}
}

// Intent is one would-be action.
type Intent struct {
	// Action names the suppressed operation: place-order, cancel-order,
	// terminate-host, stop-host, start-host, taint, untaint, start-step,
	// preempt-step.
	Action string `json:"action"`
	Pool   string `json:"pool,omitempty"`
	Host   string `json:"host,omitempty"`
	Step   string `json:"step,omitempty"`
	// Detail carries action-specific fields (quantity, instance type...).
	Detail map[string]any `json:"detail,omitempty"`
	// Repeats counts identical intents suppressed since the last emission.
	Repeats int `json:"repeats,omitempty"`
}

// Record emits the intent unless an identical one was emitted within the
// dedup interval; suppressed repeats are counted onto the next emission.
func (l *IntentLog) Record(in Intent) {
	key := fmt.Sprintf("%s|%s|%s|%s", in.Action, in.Pool, in.Host, in.Step)
	l.mu.Lock()
	now := l.clk.Now()
	if last, ok := l.lastSeen[key]; ok && now.Sub(last) < dedupInterval {
		l.repeats[key]++
		l.mu.Unlock()
		return
	}
	in.Repeats = l.repeats[key]
	l.repeats[key] = 0
	l.lastSeen[key] = now
	l.mu.Unlock()
	l.rec.Record(recorder.KindShadowIntent, in)
}

// Observation is one thing the world (or the incumbent autoscaler) did.
type Observation struct {
	// Event names what happened: escalator-taint, escalator-untaint,
	// node-joined, node-deleted, pod-started, pod-finished.
	Event string `json:"event"`
	Node  string `json:"node,omitempty"`
	Pod   string `json:"pod,omitempty"`
	Step  string `json:"step,omitempty"`
	// WaitMS is the real queue latency for pod-started (creation → start).
	WaitMS int64          `json:"wait_ms,omitempty"`
	Detail map[string]any `json:"detail,omitempty"`
}
