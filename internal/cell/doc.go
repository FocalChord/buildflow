// Package cell implements controller.CellPort and controller.CellSnapshotter
// on client-go: the real-world twin of internal/sim/simcell's kwok-style
// discrete-event stand-in (feature 13, §4.8) and the on-cluster half of the
// federated topology (F8, §4.6 "one brain, many cells").
//
// Buildflow is its own scheduler (F4): a Cell never relies on kube-scheduler
// to place a step. StartStep pins a pod to a host with Spec.NodeName before
// the pod is created, so "placement and scaling are one decision" holds
// exactly as it does for the sim twin — no bin-packing decision is ever
// re-litigated by a second scheduler underneath this one.
//
// N2 (never harm running work) is enforced at exactly one boundary: Preempt
// calls contracts.Spend immediately before the destructive delete, and
// refuses — without touching the apiserver — if the receipt does not cover
// the operation. Nothing else in this package can delete a pod.
//
// Per DR-0003, a Cell runs in-process inside the brain binary, one instance
// per cell's kube-apiserver; receipts stay process-local and a cell
// partition is modeled as informer disconnect, not process death.
package cell
