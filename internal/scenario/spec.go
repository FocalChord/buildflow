// Package scenario is the Wind Tunnel's cockpit (feature 13): named worlds
// encoded as data, executed on the discrete-event engine, with the global
// invariants I1–I6 checked on every tick of every run. Scenarios are the
// regression suite design §4.8 demands: Monday 08:55, the ICE windup
// incident, brain death mid-wave — permanent tests, not war stories.
package scenario

import (
	"fmt"
	"time"

	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/sim/simworkload"
)

// Anchor is the fixed virtual start of every scenario: Monday 2026-03-02
// 00:00 UTC. Offsets in specs are relative to it ("8h55m" is the design
// doc's Monday morning).
var Anchor = time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)

// CronReg registers scheduled demand: forecastable via the cron calendar
// AND actually arriving at fire times.
type CronReg struct {
	// Spec is a standard 5-field cron expression (UTC).
	Spec string `json:"spec"`
	// Steps arrive at each fire.
	Steps int `json:"steps"`
	// Wave templates the arrivals (class defaults to scheduled).
	Wave simworkload.Wave `json:"wave,omitempty"`
	// Deadline gives each fire's steps a completion window after the fire.
	Deadline config.Duration `json:"deadline,omitempty"`
}

// ICESpec scripts an insufficient-capacity window (offsets from Anchor).
type ICESpec struct {
	InstanceType string          `json:"instance_type"`
	Zone         string          `json:"zone"`
	From         config.Duration `json:"from"`
	Until        config.Duration `json:"until"`
}

// ThrottleSpec scripts provider API throttling.
type ThrottleSpec struct {
	From  config.Duration `json:"from"`
	Until config.Duration `json:"until"`
}

// ReclaimSpec scripts a spot reclaim storm.
type ReclaimSpec struct {
	At       config.Duration `json:"at"`
	Fraction float64         `json:"fraction"`
}

// CloudSpec parameterizes SimCloud.
type CloudSpec struct {
	BootP50         config.Duration `json:"boot_p50,omitempty"`
	BootSigma       float64         `json:"boot_sigma,omitempty"`
	APILatency      config.Duration `json:"api_latency,omitempty"`
	PhantomRate     float64         `json:"phantom_rate,omitempty"`
	MaxFillPerOrder int             `json:"max_fill_per_order,omitempty"`
	Quota           int             `json:"quota,omitempty"`
	ICE             []ICESpec       `json:"ice,omitempty"`
	Throttle        []ThrottleSpec  `json:"throttle,omitempty"`
	Reclaims        []ReclaimSpec   `json:"reclaims,omitempty"`
}

// BrainKillSpec kills the brain at At and restarts it RestartAfter later
// (brain_kill_midwave, I5).
type BrainKillSpec struct {
	At           config.Duration `json:"at"`
	RestartAfter config.Duration `json:"restart_after"`
}

// WeightChange adjusts a cell's routing weight mid-run (cell_failover).
type WeightChange struct {
	At     config.Duration `json:"at"`
	Cell   core.CellID     `json:"cell"`
	Weight float64         `json:"weight"`
}

// Assertions are the scenario's pass conditions, checked at end of run on
// top of the always-on invariants I1–I6.
type Assertions struct {
	// P95TimeToStart bounds per-class p95 (N1).
	P95TimeToStart map[core.QoSClass]config.Duration `json:"p95_time_to_start,omitempty"`
	// MaxHostHours bounds the cost proxy (budget envelope).
	MaxHostHours float64 `json:"max_host_hours,omitempty"`
	// MaxPendingAtEnd bounds the leftover queue.
	MaxPendingAtEnd int `json:"max_pending_at_end"`
	// MinStarted requires at least this many steps to have started.
	MinStarted int `json:"min_started,omitempty"`
	// AllSubmitted requires zero backpressure sheds.
	AllSubmitted bool `json:"all_submitted,omitempty"`
	// MaxLaunchesPerMinute overrides the derived I3 churn bound (0 = derived).
	MaxLaunchesPerMinute int `json:"max_launches_per_minute,omitempty"`
	// QuietWindows assert zero launches inside them (thrash_lull: a lull
	// must not liquidate-then-repurchase).
	QuietWindows []ThrottleSpec `json:"quiet_windows,omitempty"`
	// Custom names registered scenario-specific checks (checks.go).
	Custom []string `json:"custom,omitempty"`
}

// Spec is one named world.
type Spec struct {
	// Dir is the directory the spec was loaded from (set by LoadFile);
	// relative paths inside the spec resolve against it.
	Dir      string          `json:"-"`
	Name     string          `json:"name"`
	Seed     uint64          `json:"seed"`
	Duration config.Duration `json:"duration"`
	// Tick is the brain's control interval (default 15s).
	Tick config.Duration `json:"tick,omitempty"`
	// Config is the operator config under test (two knobs, N8).
	Config config.Config `json:"config"`
	// OracleErrorFactor scales duration predictions (oracle_wrong); 0 = off.
	OracleErrorFactor float64 `json:"oracle_error_factor,omitempty"`
	// Workload is the demand plane input.
	Workload struct {
		Waves []simworkload.Wave `json:"waves,omitempty"`
		Crons []CronReg          `json:"crons,omitempty"`
		// TraceFile replays a recorded demand trace (JSONL of
		// simworkload.TraceEntry), resolved relative to the spec's dir.
		TraceFile string `json:"trace_file,omitempty"`
	} `json:"workload"`
	Cloud CloudSpec `json:"cloud,omitempty"`
	// JoinP50 is host join latency in the cell (default 20s).
	JoinP50       config.Duration `json:"join_p50,omitempty"`
	BrainKill     *BrainKillSpec  `json:"brain_kill,omitempty"`
	WeightChanges []WeightChange  `json:"weight_changes,omitempty"`
	Assert        Assertions      `json:"assert"`
}

// Validate sanity-checks a spec before running.
func (s *Spec) Validate() error {
	if s.Name == "" {
		return fmt.Errorf("scenario: name required")
	}
	if s.Duration <= 0 {
		return fmt.Errorf("scenario %s: duration must be positive", s.Name)
	}
	if err := s.Config.Validate(); err != nil {
		return fmt.Errorf("scenario %s: %w", s.Name, err)
	}
	return nil
}
