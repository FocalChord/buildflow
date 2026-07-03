package cell

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"

	"github.com/buildflow-dev/buildflow/internal/core"
)

// Taint implements controller.CellPort: it adds (on=true) or removes
// (on=false) the draining NoSchedule taint on host's node, retrying on
// update conflicts (another writer touched the node between Get and
// Update). This is Escalator's taint-and-wait drain mechanism, kept
// verbatim — the taint stops new claims from landing, it does not evict
// anything already running (eviction is Preempt's job, gated by N2).
func (c *Cell) Taint(ctx context.Context, _ core.PoolKey, host core.HostID, on bool) error {
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		node, err := c.clientset.CoreV1().Nodes().Get(ctx, string(host), metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get node: %w", err)
		}
		next, changed := withDrainingTaint(node.Spec.Taints, on)
		if !changed {
			return nil
		}
		node.Spec.Taints = next
		_, err = c.clientset.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		return fmt.Errorf("cell: taint host %s (on=%v): %w", host, on, err)
	}
	return nil
}

// withDrainingTaint returns taints with TaintDraining added (on=true) or
// removed (on=false), and whether the result differs from the input —
// letting Taint skip a no-op Update when the node is already in the wanted
// state.
func withDrainingTaint(taints []corev1.Taint, on bool) ([]corev1.Taint, bool) {
	idx := -1
	for i, t := range taints {
		if t.Key == TaintDraining {
			idx = i
			break
		}
	}
	if on {
		if idx >= 0 {
			return taints, false
		}
		return append(append([]corev1.Taint{}, taints...), corev1.Taint{
			Key:    TaintDraining,
			Effect: corev1.TaintEffectNoSchedule,
		}), true
	}
	if idx < 0 {
		return taints, false
	}
	next := append([]corev1.Taint{}, taints[:idx]...)
	next = append(next, taints[idx+1:]...)
	return next, true
}

// hasDrainingTaint reports whether node carries the draining taint.
func hasDrainingTaint(node *corev1.Node) bool {
	for _, t := range node.Spec.Taints {
		if t.Key == TaintDraining {
			return true
		}
	}
	return false
}
