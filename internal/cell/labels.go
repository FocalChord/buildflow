package cell

import (
	"fmt"

	"github.com/buildflow-dev/buildflow/internal/core"
)

// Node and pod labels/annotations this package reads and writes. Every
// object Buildflow owns on a cell's apiserver carries LabelManaged=true, so
// a shared cluster with other workloads never leaks into this package's view
// of the world (mirrors internal/provider/aws's buildflow:managed tag).
const (
	// LabelManaged marks a node or pod as Buildflow-owned.
	LabelManaged = "buildflow.dev/managed"
	// LabelPoolCell, LabelPoolTier, LabelPoolArch and LabelPoolLane
	// round-trip a core.PoolKey through node labels (F4: shape-segregated
	// pools). Cell = which cell, Tier = "1x"/"2x"/"4x"/"8x", Arch =
	// "amd64"/"arm64", Lane = "ondemand"/"spot".
	LabelPoolCell = "buildflow.dev/pool-cell"
	LabelPoolTier = "buildflow.dev/pool-tier"
	LabelPoolArch = "buildflow.dev/pool-arch"
	LabelPoolLane = "buildflow.dev/pool-lane"

	// LabelStep, LabelTenant, LabelClass and LabelContract identify a step's
	// pod: its core.StepID, core.TenantID, core.QoSClass and core.Contract
	// (rendered via their String() forms) respectively.
	LabelStep     = "buildflow.dev/step"
	LabelTenant   = "buildflow.dev/tenant"
	LabelClass    = "buildflow.dev/class"
	LabelContract = "buildflow.dev/contract"

	// AnnotationStepJSON carries the full core.Step, JSON-encoded, so
	// SnapshotCell can reconstruct exact step state (tier, timeout,
	// deadline, requests, ...) from nothing but the live apiserver — the
	// recovery path I5 requires.
	AnnotationStepJSON = "buildflow.dev/step-json"

	// TaintDraining is the NoSchedule taint Taint(ctx, ..., true) applies:
	// Escalator's taint-and-wait, kept verbatim (F7 drain semantics). It
	// stops new claims from landing on the host; it does not evict what is
	// already running there — eviction is Preempt's job, gated by N2.
	TaintDraining = "buildflow.dev/draining"
)

// PoolToLabels renders a core.PoolKey as the node label set a Cell attaches
// to every host it manages, so PoolFromLabels can recover it losslessly.
func PoolToLabels(p core.PoolKey) map[string]string {
	return map[string]string{
		LabelManaged:  "true",
		LabelPoolCell: string(p.Cell),
		LabelPoolTier: p.Tier.String(),
		LabelPoolArch: string(p.Arch),
		LabelPoolLane: string(p.Lane),
	}
}

// PoolFromLabels inverts PoolToLabels. It fails closed on a missing or
// malformed pool label rather than guessing at intent — callers treat a
// node without a well-formed pool identity as not one of ours (mirrors
// internal/provider/aws.poolFromTags).
func PoolFromLabels(labels map[string]string) (core.PoolKey, error) {
	tierStr, ok := labels[LabelPoolTier]
	if !ok {
		return core.PoolKey{}, fmt.Errorf("cell: missing label %s", LabelPoolTier)
	}
	tier, err := parseTier(tierStr)
	if err != nil {
		return core.PoolKey{}, fmt.Errorf("cell: label %s: %w", LabelPoolTier, err)
	}
	arch := core.Arch(labels[LabelPoolArch])
	if arch != core.ArchAMD64 && arch != core.ArchARM64 {
		return core.PoolKey{}, fmt.Errorf("cell: label %s: unknown arch %q", LabelPoolArch, labels[LabelPoolArch])
	}
	lane := core.Lane(labels[LabelPoolLane])
	if lane != core.LaneOnDemand && lane != core.LaneSpot {
		return core.PoolKey{}, fmt.Errorf("cell: label %s: unknown lane %q", LabelPoolLane, labels[LabelPoolLane])
	}
	cell, ok := labels[LabelPoolCell]
	if !ok || cell == "" {
		return core.PoolKey{}, fmt.Errorf("cell: missing label %s", LabelPoolCell)
	}
	return core.PoolKey{
		Cell: core.CellID(cell),
		Tier: tier,
		Arch: arch,
		Lane: lane,
	}, nil
}

// parseTier inverts core.Tier.String() ("4x"), mirroring
// internal/provider/aws.parseTier (each side of the platform that must
// round-trip a PoolKey through a string carries its own tiny inverse; core
// deliberately defines only the forward direction).
func parseTier(s string) (core.Tier, error) {
	var n int
	if _, err := fmt.Sscanf(s, "%dx", &n); err != nil {
		return 0, fmt.Errorf("bad tier %q: %w", s, err)
	}
	t := core.Tier(n)
	if !t.Valid() {
		return 0, fmt.Errorf("invalid tier %d", n)
	}
	return t, nil
}

// contractLabel renders a core.Contract for the LabelContract value.
func contractLabel(c core.Contract) string { return c.String() }
