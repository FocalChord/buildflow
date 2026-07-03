package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/core"
)

const valid = `
version: 1
cells:
  - {name: cell-a, weight: 2}
  - {name: cell-b, weight: 1}
classes:
  interactive: {slo_p95_time_to_start: "10s", posture: aggressive}
  scheduled:   {slo_p95_time_to_start: "5m",  posture: frugal}
pools:
  - tier: 4
    arch: arm64
    lane: ondemand
    slots_per_host: 4
    max_host_age: "72h"
    fallback:
      - {instance_type: m7g.4xlarge, zone: az-a}
      - {instance_type: m7g.4xlarge, zone: az-b}
  - tier: 8
    arch: arm64
    lane: ondemand
    slots_per_host: 2
    fallback:
      - {instance_type: m7g.8xlarge, zone: az-a}
tenancy: {burst_credits: 200, refill_per_minute: 60}
`

func TestValidConfigLoads(t *testing.T) {
	c, err := config.Parse([]byte(valid))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got := c.Classes[core.ClassInteractive].SLOP95TimeToStart.Std(); got != 10*time.Second {
		t.Fatalf("interactive SLO = %v, want 10s", got)
	}
	if len(c.Pools) != 2 || c.Pools[0].Fallback[1].Zone != "az-b" {
		t.Fatalf("pools parsed wrong: %+v", c.Pools)
	}
}

func TestUnknownFieldRejected(t *testing.T) {
	bad := strings.Replace(valid, "tenancy:", "scale_up_threshold_percent: 90\ntenancy:", 1)
	if _, err := config.Parse([]byte(bad)); err == nil {
		t.Fatal("a typo'd/legacy knob must fail loudly, not silently do nothing")
	}
}

func TestValidationReportsEveryProblemWithActions(t *testing.T) {
	_, err := config.Parse([]byte(`
version: 2
cells: []
classes:
  interactive: {slo_p95_time_to_start: "10s", posture: extravagant}
pools:
  - tier: 3
    arch: sparc
    lane: ondemand
    slots_per_host: 0
    fallback: []
`))
	if err == nil {
		t.Fatal("want validation errors")
	}
	msg := err.Error()
	for _, want := range []string{
		"version:", "cells:", "posture", "tier: 3", "sparc",
		"slots_per_host", "fallback", "N4",
	} {
		if !strings.Contains(msg, want) {
			t.Fatalf("validation message missing %q:\n%s", want, msg)
		}
	}
	// Actionable: tells the operator what to do, not just what is wrong.
	if !strings.Contains(msg, "set `version: 1`") {
		t.Fatalf("message not actionable:\n%s", msg)
	}
}

func TestDeriveFromTwoKnobs(t *testing.T) {
	pool4 := config.PoolSpec{Tier: core.Tier4x, Arch: core.ArchARM64, Lane: core.LaneOnDemand, SlotsPerHost: 4}
	pool8 := config.PoolSpec{Tier: core.Tier8x, Arch: core.ArchARM64, Lane: core.LaneOnDemand, SlotsPerHost: 2}

	aggressive := config.ClassPolicy{SLOP95TimeToStart: config.Duration(10 * time.Second), Posture: config.PostureAggressive}
	frugal := config.ClassPolicy{SLOP95TimeToStart: config.Duration(5 * time.Minute), Posture: config.PostureFrugal}

	da := config.Derive(aggressive, pool4)
	if da.Tuning.Fractile != 0.95 {
		t.Fatalf("aggressive fractile = %v, want 0.95", da.Tuning.Fractile)
	}
	// 20×10s = 200s < 5m floor.
	if da.Tuning.ShrinkHold != 5*time.Minute {
		t.Fatalf("shrink hold = %v, want 5m floor", da.Tuning.ShrinkHold)
	}
	if da.LaunchBurst != 40 {
		t.Fatalf("aggressive launch burst = %d, want 40", da.LaunchBurst)
	}

	df := config.Derive(frugal, pool4)
	if df.Tuning.Fractile != 0.60 {
		t.Fatalf("frugal fractile = %v, want 0.60", df.Tuning.Fractile)
	}
	// 20×5m = 100m capped at 30m.
	if df.Tuning.ShrinkHold != 30*time.Minute {
		t.Fatalf("frugal shrink hold = %v, want 30m cap", df.Tuning.ShrinkHold)
	}

	// Surge floor: 8x pools keep a warm host under non-frugal postures
	// (large_tier_starvation), frugal accepts the risk.
	if got := config.Derive(aggressive, pool8).Tuning.SurgeFloorHosts; got != 1 {
		t.Fatalf("8x aggressive surge floor = %d, want 1", got)
	}
	if got := config.Derive(frugal, pool8).Tuning.SurgeFloorHosts; got != 0 {
		t.Fatalf("8x frugal surge floor = %d, want 0", got)
	}

	if da.BreakerThreshold != 3 || da.BreakerHold != 2*da.OrderDeadline {
		t.Fatalf("breaker derivation wrong: %+v", da)
	}
}

func TestPolicyFor(t *testing.T) {
	c, err := config.Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.PolicyFor(core.ClassInteractive); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PolicyFor("batch"); err == nil {
		t.Fatal("unknown class must error")
	}
}
