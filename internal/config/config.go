// Package config implements the two-knob operator interface (N8, §4.7):
// per step-class, exactly a start-latency SLO and a budget posture. Every
// internal threshold — newsvendor fractiles, hysteresis bands, shrink
// holds, actuation rates, order deadlines — is derived from those two
// inputs and the pool shape, versioned, and auditable. There is no
// taint_upper_capacity_threshold here and there never will be
// (Appendix A.2).
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/FocalChord/buildflow/internal/core"
	"github.com/FocalChord/buildflow/internal/inventory"
)

// Posture is the budget knob: how much idle capacity the operator will pay
// for SLO insurance.
type Posture string

// The three postures. They map to newsvendor fractiles: the probability
// that a demand burst within the acquisition lead time is served entirely
// from warm inventory.
const (
	PostureFrugal     Posture = "frugal"
	PostureBalanced   Posture = "balanced"
	PostureAggressive Posture = "aggressive"
)

// Duration wraps time.Duration for YAML ("10s", "5m").
type Duration time.Duration

// UnmarshalJSON parses Go duration strings.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("want a duration string like \"10s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q (examples: \"10s\", \"5m\", \"2h\"): %w", s, err)
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON renders the duration string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// Std returns the underlying time.Duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

// ClassPolicy is the operator's complete control surface for one step
// class: two knobs (N8).
type ClassPolicy struct {
	// SLOP95TimeToStart is the class's p95 time-to-start objective (N1).
	SLOP95TimeToStart Duration `json:"slo_p95_time_to_start"`
	// Posture is the budget posture.
	Posture Posture `json:"posture"`
}

// FallbackRung is one rung of a pool's ordered fallback chain (N4).
type FallbackRung struct {
	InstanceType string `json:"instance_type"`
	Zone         string `json:"zone"`
}

// PoolSpec declares one shape-segregated pool (F4).
type PoolSpec struct {
	Tier         core.Tier      `json:"tier"`
	Arch         core.Arch      `json:"arch"`
	Lane         core.Lane      `json:"lane"`
	SlotsPerHost int            `json:"slots_per_host"`
	MaxHostAge   Duration       `json:"max_host_age,omitempty"`
	Fallback     []FallbackRung `json:"fallback"`
}

// Key returns the pool's key within a cell.
func (p PoolSpec) Key(cell core.CellID) core.PoolKey {
	return core.PoolKey{Cell: cell, Tier: p.Tier, Arch: p.Arch, Lane: p.Lane}
}

// CellSpec names a federation cell and its routing weight (F8).
type CellSpec struct {
	Name   core.CellID `json:"name"`
	Weight float64     `json:"weight"`
}

// Tenancy configures the fairness meter (N7).
type Tenancy struct {
	BurstCredits    float64 `json:"burst_credits"`
	RefillPerMinute float64 `json:"refill_per_minute"`
}

// ShadowNodeGroup maps an incumbent fleet's nodes into a Buildflow pool
// for shadow mode (N5): nodes matching Selector are adopted as hosts of
// the (Tier, Arch, Lane) pool. ASG is informational — it names the
// incumbent's scaling group in intents and reports.
type ShadowNodeGroup struct {
	Selector string    `json:"selector"`
	Tier     core.Tier `json:"tier"`
	Arch     core.Arch `json:"arch"`
	Lane     core.Lane `json:"lane"`
	ASG      string    `json:"asg,omitempty"`
}

// ShadowSpec configures shadow mode: observe the live cluster and demand,
// decide everything, actuate nothing (N5: simulator → shadow → canary →
// fleet).
type ShadowSpec struct {
	// Namespaces to watch for workload pods (the demand signal).
	Namespaces []string `json:"namespaces"`
	// StepNameLabel is the pod label carrying the human step name; it
	// feeds contract inference (§4.4). Empty falls back to the pod name.
	StepNameLabel string `json:"step_name_label,omitempty"`
	// TenantLabel is the pod label carrying the tenant identity (N7).
	TenantLabel string `json:"tenant_label,omitempty"`
	// ContractLabel, when set on a pod (PROTECTED|RESTARTABLE|
	// CHECKPOINTABLE), overrides inference.
	ContractLabel string `json:"contract_label,omitempty"`
	// TierMemoryBase is the 1x tier's memory request ("4Gi" default);
	// pods bucket into 1x/2x/4x/8x by multiples of it.
	TierMemoryBase string `json:"tier_memory_base,omitempty"`
	// IncumbentTaintKey is the incumbent autoscaler's drain taint, observed
	// and recorded for comparison (default "atlassian.com/escalator").
	IncumbentTaintKey string `json:"incumbent_taint_key,omitempty"`
	// NodeGroups map incumbent node sets into Buildflow pools.
	NodeGroups []ShadowNodeGroup `json:"node_groups"`
}

// Config is the complete operator-facing configuration.
type Config struct {
	Version int                           `json:"version"`
	Cells   []CellSpec                    `json:"cells"`
	Classes map[core.QoSClass]ClassPolicy `json:"classes"`
	Pools   []PoolSpec                    `json:"pools"`
	Tenancy Tenancy                       `json:"tenancy"`
	// Shadow, when present, configures shadow mode (N5). It changes
	// nothing about how decisions are made — only that they are recorded
	// instead of actuated.
	Shadow *ShadowSpec `json:"shadow,omitempty"`
}

// Load reads, parses, and validates a config file. Unknown fields are
// errors: a typo'd knob must fail loudly, not silently do nothing.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	return Parse(raw)
}

// Parse parses and validates config bytes.
func Parse(raw []byte) (*Config, error) {
	var c Config
	if err := yaml.UnmarshalStrict(raw, &c); err != nil {
		return nil, fmt.Errorf("config: parse: %w", err)
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// Validate checks the config and returns every problem at once, each with
// the action that fixes it — an operator at 09:00 Monday does not want a
// scavenger hunt.
func (c *Config) Validate() error {
	var problems []string
	bad := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}

	if c.Version != 1 {
		bad("version: got %d, this build supports 1 (set `version: 1`)", c.Version)
	}
	if len(c.Cells) == 0 {
		bad("cells: at least one cell is required (e.g. `cells: [{name: cell-a, weight: 1}]`)")
	}
	seenCell := map[core.CellID]bool{}
	for i, cell := range c.Cells {
		if cell.Name == "" {
			bad("cells[%d].name: empty (give the cell a name)", i)
		}
		if seenCell[cell.Name] {
			bad("cells[%d].name: duplicate %q", i, cell.Name)
		}
		seenCell[cell.Name] = true
		if cell.Weight < 0 {
			bad("cells[%d].weight: %v is negative (weights are ≥ 0)", i, cell.Weight)
		}
	}
	if len(c.Classes) == 0 {
		bad("classes: at least one class is required (interactive and/or scheduled)")
	}
	for name, cp := range c.Classes {
		if name != core.ClassInteractive && name != core.ClassScheduled {
			bad("classes.%s: unknown class (valid: interactive, scheduled)", name)
		}
		if cp.SLOP95TimeToStart <= 0 {
			bad("classes.%s.slo_p95_time_to_start: must be positive (e.g. \"10s\" interactive, \"5m\" scheduled)", name)
		}
		switch cp.Posture {
		case PostureFrugal, PostureBalanced, PostureAggressive:
		default:
			bad("classes.%s.posture: %q is not a posture (valid: frugal, balanced, aggressive)", name, cp.Posture)
		}
	}
	if len(c.Pools) == 0 {
		bad("pools: at least one pool is required")
	}
	seenPool := map[string]bool{}
	for i, p := range c.Pools {
		if !p.Tier.Valid() {
			bad("pools[%d].tier: %d is not a tier (valid: 1, 2, 4, 8)", i, int(p.Tier))
		}
		if p.Arch != core.ArchAMD64 && p.Arch != core.ArchARM64 {
			bad("pools[%d].arch: %q (valid: amd64, arm64)", i, p.Arch)
		}
		if p.Lane != core.LaneOnDemand && p.Lane != core.LaneSpot {
			bad("pools[%d].lane: %q (valid: ondemand, spot)", i, p.Lane)
		}
		id := fmt.Sprintf("%s/%s/%s", p.Tier, p.Arch, p.Lane)
		if seenPool[id] {
			bad("pools[%d]: duplicate pool shape %s", i, id)
		}
		seenPool[id] = true
		if p.SlotsPerHost < 1 {
			bad("pools[%d].slots_per_host: %d (must be ≥ 1)", i, p.SlotsPerHost)
		}
		if len(p.Fallback) == 0 {
			bad("pools[%d].fallback: empty — every pool needs an ordered fallback chain (N4); list at least one {instance_type, zone}", i)
		}
		for j, r := range p.Fallback {
			if r.InstanceType == "" || r.Zone == "" {
				bad("pools[%d].fallback[%d]: instance_type and zone are both required", i, j)
			}
		}
		if p.MaxHostAge != 0 && p.MaxHostAge.Std() < time.Hour {
			bad("pools[%d].max_host_age: %s is under 1h — rotation this fast torches caches (F7); raise it or omit it", i, p.MaxHostAge.Std())
		}
	}
	if c.Tenancy.BurstCredits < 0 || c.Tenancy.RefillPerMinute < 0 {
		bad("tenancy: burst_credits and refill_per_minute must be ≥ 0")
	}
	if sh := c.Shadow; sh != nil {
		if len(sh.Namespaces) == 0 {
			bad("shadow.namespaces: at least one namespace to watch is required")
		}
		if len(sh.NodeGroups) == 0 {
			bad("shadow.node_groups: at least one node group mapping is required (e.g. selector nodegroup=builders)")
		}
		for i, g := range sh.NodeGroups {
			if g.Selector == "" {
				bad("shadow.node_groups[%d].selector: empty (e.g. \"nodegroup=builders\")", i)
			}
			id := fmt.Sprintf("%s/%s/%s", g.Tier, g.Arch, g.Lane)
			if !seenPool[id] {
				bad("shadow.node_groups[%d]: pool %s is not declared under pools — shadow sizes real pools, add it", i, id)
			}
		}
	}

	if len(problems) > 0 {
		sort.Strings(problems)
		return fmt.Errorf("config: %d problem(s):\n  - %s", len(problems), strings.Join(problems, "\n  - "))
	}
	return nil
}

// ErrNoPolicy is returned when a class has no policy configured.
var ErrNoPolicy = errors.New("config: no policy for class")

// Derived is the complete derived control surface for one (class, pool)
// pair — every quantity Appendix A.2 lists as a hand-tuned constant,
// computed from the two knobs (N8). It is recorded in run.meta so every
// run's actual parameters are auditable (N5).
type Derived struct {
	// Tuning feeds the warm inventory manager.
	Tuning inventory.Tuning `json:"tuning"`
	// OrderDeadline is the stall bound on capacity orders: an order not
	// filled within it is cancelled and re-placed down the fallback chain.
	OrderDeadline time.Duration `json:"order_deadline"`
	// LaunchBurst and LaunchRefillPerMin are the actuation token bucket
	// (N3): how many host launches a pool may burst, and the sustained rate.
	LaunchBurst        int     `json:"launch_burst"`
	LaunchRefillPerMin float64 `json:"launch_refill_per_min"`
	// BreakerThreshold consecutive provider failures open a (type, zone)
	// breaker; BreakerHold is how long it stays open before a probe.
	BreakerThreshold int           `json:"breaker_threshold"`
	BreakerHold      time.Duration `json:"breaker_hold"`
}

// fractile maps posture to the newsvendor critical fractile: the chance a
// lead-time demand burst is fully served warm. Cu/(Cu+Co) with the posture
// setting the implied cost ratio.
func fractile(p Posture) float64 {
	switch p {
	case PostureFrugal:
		return 0.60
	case PostureAggressive:
		return 0.95
	default:
		return 0.80
	}
}

// Derive computes the control surface for a class and pool. The formulas
// are v1's documented heuristics — deliberately simple, all in one place,
// and replaceable without touching the two knobs:
//
//   - fractile: posture → 0.60 / 0.80 / 0.95
//   - shrink hold: max(20×SLO, 5m) capped at 30m — a lull shorter than the
//     hold cannot liquidate warm capacity (thrash_lull)
//   - surge floor: 8x pools hold ≥1 warm host under any non-frugal posture
//     (large_tier_starvation: aggregate math must never starve big tiers)
//   - order deadline: max(3×lead prior, 2m) — stalled asks die fast (ICE)
//   - launch bucket: burst 2×slots-worth of hosts…, refill posture-scaled
//   - breaker: 3 failures open, hold 2×order deadline
func Derive(class ClassPolicy, pool PoolSpec) Derived {
	slo := class.SLOP95TimeToStart.Std()
	t := inventory.DefaultTuning()
	t.Fractile = fractile(class.Posture)

	hold := 20 * slo
	if hold < 5*time.Minute {
		hold = 5 * time.Minute
	}
	if hold > 30*time.Minute {
		hold = 30 * time.Minute
	}
	t.ShrinkHold = hold

	if pool.Tier == core.Tier8x && class.Posture != PostureFrugal {
		t.SurgeFloorHosts = 1
	}

	lead := t.LeadTimePrior
	orderDeadline := 3 * lead
	if orderDeadline < 2*time.Minute {
		orderDeadline = 2 * time.Minute
	}

	burst := 20
	refill := 10.0
	if class.Posture == PostureAggressive {
		burst, refill = 40, 20
	}
	if class.Posture == PostureFrugal {
		burst, refill = 10, 5
	}

	return Derived{
		Tuning:             t,
		OrderDeadline:      orderDeadline,
		LaunchBurst:        burst,
		LaunchRefillPerMin: refill,
		BreakerThreshold:   3,
		BreakerHold:        2 * orderDeadline,
	}
}

// PolicyFor returns the class policy or ErrNoPolicy.
func (c *Config) PolicyFor(class core.QoSClass) (ClassPolicy, error) {
	p, ok := c.Classes[class]
	if !ok {
		return ClassPolicy{}, fmt.Errorf("%w: %s", ErrNoPolicy, class)
	}
	return p, nil
}
