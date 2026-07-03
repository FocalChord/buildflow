package cell

import (
	"encoding/json"
	"sort"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// SnapshotCell implements controller.CellSnapshotter (I5: brain recovery):
// it reconstructs every managed, joined host and the steps running on it
// entirely from informer cache state (no apiserver round trip), so a
// restarted brain can rebuild its placement view without waiting out a
// fresh watch's relist. Hosts and, within each host, steps are returned in
// deterministic (name-sorted) order.
func (c *Cell) SnapshotCell() []controller.CellHostSnapshot {
	nodes, err := c.nodeLister.List(labels.Everything())
	if err != nil {
		c.log.Warn("cell: SnapshotCell: list nodes", "error", err)
		return nil
	}
	pods, err := c.podLister.Pods(c.namespace).List(labels.Everything())
	if err != nil {
		c.log.Warn("cell: SnapshotCell: list pods", "error", err)
		return nil
	}

	stepsByHost := make(map[core.HostID][]core.Step)
	for _, pod := range pods {
		if pod.Labels[LabelManaged] != "true" {
			continue
		}
		// A pod that already reached a terminal phase is no longer a
		// "running step" for recovery purposes, even if the object lingers
		// before garbage collection or an operator inspects it — this
		// mirrors internal/sim/simcell.SnapshotCell, whose hosts map drops
		// a sandbox the instant it finishes.
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		step, ok := stepFromPod(pod)
		if !ok {
			c.log.Warn("cell: SnapshotCell: pod missing/invalid step annotation", "pod", pod.Name)
			continue
		}
		host := core.HostID(pod.Spec.NodeName)
		stepsByHost[host] = append(stepsByHost[host], step)
	}

	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Name < nodes[j].Name })
	out := make([]controller.CellHostSnapshot, 0, len(nodes))
	for _, node := range nodes {
		if node.Labels[LabelManaged] != "true" || !nodeReady(node) {
			continue
		}
		pool, err := PoolFromLabels(node.Labels)
		if err != nil {
			c.log.Warn("cell: SnapshotCell: node has invalid pool labels", "node", node.Name, "error", err)
			continue
		}
		host := core.HostID(node.Name)
		steps := stepsByHost[host]
		sort.Slice(steps, func(i, j int) bool { return steps[i].ID < steps[j].ID })
		out = append(out, controller.CellHostSnapshot{
			Pool:    pool,
			Host:    host,
			Tainted: hasDrainingTaint(node),
			Steps:   steps,
		})
	}
	return out
}

// stepFromPod reconstructs a core.Step from a managed pod's step-json
// annotation. ok is false if the annotation is absent or malformed.
func stepFromPod(pod *corev1.Pod) (core.Step, bool) {
	raw, ok := pod.Annotations[AnnotationStepJSON]
	if !ok {
		return core.Step{}, false
	}
	var s core.Step
	if err := json.Unmarshal([]byte(raw), &s); err != nil {
		return core.Step{}, false
	}
	return s, true
}
