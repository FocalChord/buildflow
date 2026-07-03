package cell

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// Events implements controller.CellPort: it drains every CellEvent the
// informer callbacks have appended since the last call, in delivery order.
// Within one informer's watch, delivery order is deterministic (client-go
// guarantees in-order delivery per object and per watch stream); ordering
// across the node and pod informers is whatever order the two callbacks
// actually fired in, exactly as design's port abstraction promises no more
// than (I6 applies within a single event source, not across two).
func (c *Cell) Events(_ context.Context) ([]controller.CellEvent, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.queue
	c.queue = nil
	return out, nil
}

// enqueue appends one event to the drain queue under mu.
func (c *Cell) enqueue(e controller.CellEvent) {
	c.mu.Lock()
	c.queue = append(c.queue, e)
	c.mu.Unlock()
}

// onNodeAddOrUpdate handles both informer Add and Update callbacks for
// nodes: it remembers the node's pool (needed later for pod-finish events,
// which carry no pool label of their own) and emits CellHostJoined exactly
// once, the first time a managed node is observed Ready.
func (c *Cell) onNodeAddOrUpdate(obj any) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return
	}
	if node.Labels[LabelManaged] != "true" {
		return
	}
	pool, err := PoolFromLabels(node.Labels)
	if err != nil {
		c.log.Warn("cell: managed node has invalid pool labels", "node", node.Name, "error", err)
		return
	}
	host := core.HostID(node.Name)
	ready := nodeReady(node)

	c.mu.Lock()
	c.hostPools[host] = pool
	shouldEmit := ready && !c.joined[host]
	if shouldEmit {
		c.joined[host] = true
	}
	c.mu.Unlock()

	if shouldEmit {
		c.enqueue(controller.CellEvent{Kind: controller.CellHostJoined, Pool: pool, Host: host})
	}
}

// onNodeDelete handles the informer Delete callback for nodes: it emits
// CellHostLeft for any node that previously joined. A node deleted before
// ever reporting Ready never joined, so nothing left, either (paired
// events, mirroring internal/sim/simcell: only known hosts can die).
func (c *Cell) onNodeDelete(obj any) {
	node, ok := asNode(obj)
	if !ok {
		return
	}
	if node.Labels[LabelManaged] != "true" {
		return
	}
	host := core.HostID(node.Name)

	c.mu.Lock()
	pool, wasJoined := c.hostPools[host], c.joined[host]
	delete(c.hostPools, host)
	delete(c.joined, host)
	c.mu.Unlock()

	if wasJoined {
		c.enqueue(controller.CellEvent{Kind: controller.CellHostLeft, Pool: pool, Host: host})
	} else {
		c.log.Info("cell: node deleted before ever reporting ready", "node", host)
	}
}

// onPodAddOrUpdate handles both informer Add and Update callbacks for pods,
// checking whether the pod has reached a terminal phase worth reporting.
func (c *Cell) onPodAddOrUpdate(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	c.maybeFinish(pod)
}

// maybeFinish emits CellStepFinished the first time a managed pod is
// observed Succeeded or Failed. Any other phase (including a pod deleted
// out from under a running step — see onPodDelete) is not a finish.
func (c *Cell) maybeFinish(pod *corev1.Pod) {
	if pod.Labels[LabelManaged] != "true" {
		return
	}
	var passed bool
	switch pod.Status.Phase {
	case corev1.PodSucceeded:
		passed = true
	case corev1.PodFailed:
		passed = false
	default:
		return
	}
	stepID := core.StepID(pod.Labels[LabelStep])
	if stepID == "" {
		return
	}
	host := core.HostID(pod.Spec.NodeName)

	c.mu.Lock()
	if _, already := c.finished[stepID]; already {
		c.mu.Unlock()
		return
	}
	c.finished[stepID] = struct{}{}
	pool := c.hostPools[host]
	c.mu.Unlock()

	c.enqueue(controller.CellEvent{Kind: controller.CellStepFinished, Pool: pool, Host: host, Step: stepID, Passed: passed})
}

// onPodDelete handles the informer Delete callback for pods. A pod that
// already reported Succeeded/Failed needs no further action beyond
// bookkeeping cleanup. A pod deleted while still Pending or Running emits
// nothing — mirroring internal/sim/simcell exactly: a Preempt-initiated
// delete is not re-announced (the brain that called Preempt already knows),
// and an externally deleted running pod is a loss the node-loss path
// reconciles, not a synthetic per-step event in v1 — but it is logged so
// the loss is at least observable.
func (c *Cell) onPodDelete(obj any) {
	pod, ok := asPod(obj)
	if !ok {
		return
	}
	if pod.Labels[LabelManaged] != "true" {
		return
	}
	stepID := core.StepID(pod.Labels[LabelStep])

	c.mu.Lock()
	_, alreadyFinished := c.finished[stepID]
	delete(c.finished, stepID)
	c.mu.Unlock()

	if !alreadyFinished {
		switch pod.Status.Phase {
		case corev1.PodSucceeded, corev1.PodFailed:
			// Reached a terminal phase and was deleted before this
			// informer observed the update (race with a fast reaper);
			// nothing was ever emitted for it and nothing needs to be.
		default:
			c.log.Info("cell: pod deleted while pending/running",
				"step", stepID, "node", pod.Spec.NodeName, "phase", pod.Status.Phase)
		}
	}
}

// nodeReady reports whether n's NodeReady condition is True.
func nodeReady(n *corev1.Node) bool {
	for _, cond := range n.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// asNode unwraps a node object from either a direct pointer or a
// cache.DeletedFinalStateUnknown tombstone (delivered when a delete event is
// missed and only later inferred from a relist).
func asNode(obj any) (*corev1.Node, bool) {
	if n, ok := obj.(*corev1.Node); ok {
		return n, true
	}
	tomb, ok := obj.(cache.DeletedFinalStateUnknown)
	if !ok {
		return nil, false
	}
	n, ok := tomb.Obj.(*corev1.Node)
	return n, ok
}

// asPod is asNode's pod counterpart.
func asPod(obj any) (*corev1.Pod, bool) {
	if p, ok := obj.(*corev1.Pod); ok {
		return p, true
	}
	tomb, ok := obj.(cache.DeletedFinalStateUnknown)
	if !ok {
		return nil, false
	}
	p, ok := tomb.Obj.(*corev1.Pod)
	return p, ok
}
