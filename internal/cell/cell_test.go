package cell_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/buildflow-dev/buildflow/internal/cell"
	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

const testNamespace = "buildflow"

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func testPool() core.PoolKey {
	return core.PoolKey{Cell: "cell-a", Tier: core.Tier1x, Arch: core.ArchARM64, Lane: core.LaneOnDemand}
}

func testStep(id string) core.Step {
	return core.Step{
		ID:       core.StepID(id),
		Tenant:   "acme",
		Repo:     "acme/widgets",
		Name:     "build",
		Tier:     core.Tier1x,
		Arch:     core.ArchARM64,
		Class:    core.ClassInteractive,
		Contract: core.RESTARTABLE,
		Timeout:  time.Hour,
		Requests: core.Resources{MilliCPU: 1000, MemoryMiB: 2048},
	}
}

// testNode builds a Node carrying pool labels and, optionally, a True
// NodeReady condition.
func testNode(name string, pool core.PoolKey, ready bool) *corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: cell.PoolToLabels(pool)},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}},
		},
	}
}

// pollEvents drains Events until at least want events have accumulated or
// timeout elapses; it fails the test on timeout. Short polling intervals
// with a bounded deadline, not control-logic sleeping (N9 applies to the
// package under test, not to test scaffolding waiting on a real watch).
func pollEvents(t *testing.T, c *cell.Cell, want int, timeout time.Duration) []controller.CellEvent {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got []controller.CellEvent
	for time.Now().Before(deadline) {
		evs, err := c.Events(context.Background())
		if err != nil {
			t.Fatalf("Events: %v", err)
		}
		got = append(got, evs...)
		if len(got) >= want {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d event(s), got %d: %+v", want, len(got), got)
	return nil
}

// assertNoMoreEvents polls for a short, bounded window and fails if any
// event arrives — used to prove an event fires exactly once.
func assertNoMoreEvents(t *testing.T, c *cell.Cell, window time.Duration) {
	t.Helper()
	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		evs, err := c.Events(context.Background())
		if err != nil {
			t.Fatalf("Events: %v", err)
		}
		if len(evs) > 0 {
			t.Fatalf("unexpected extra event(s): %+v", evs)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPoolToFromLabelsRoundTrip(t *testing.T) {
	for _, p := range []core.PoolKey{
		{Cell: "cell-a", Tier: core.Tier1x, Arch: core.ArchARM64, Lane: core.LaneOnDemand},
		{Cell: "cell-b", Tier: core.Tier8x, Arch: core.ArchAMD64, Lane: core.LaneSpot},
	} {
		got, err := cell.PoolFromLabels(cell.PoolToLabels(p))
		if err != nil {
			t.Fatalf("PoolFromLabels: %v", err)
		}
		if got != p {
			t.Fatalf("round trip = %+v, want %+v", got, p)
		}
	}
}

func TestPoolFromLabelsRejectsMalformed(t *testing.T) {
	cases := []map[string]string{
		{},
		{cell.LabelPoolTier: "9x", cell.LabelPoolArch: "arm64", cell.LabelPoolLane: "ondemand", cell.LabelPoolCell: "c"},
		{cell.LabelPoolTier: "4x", cell.LabelPoolArch: "sparc", cell.LabelPoolLane: "ondemand", cell.LabelPoolCell: "c"},
		{cell.LabelPoolTier: "4x", cell.LabelPoolArch: "arm64", cell.LabelPoolLane: "reserved", cell.LabelPoolCell: "c"},
	}
	for i, labels := range cases {
		if _, err := cell.PoolFromLabels(labels); err == nil {
			t.Fatalf("case %d: expected error for %+v", i, labels)
		}
	}
}

func TestStartStepCreatesPinnedPod(t *testing.T) {
	cs := fake.NewClientset()
	c, err := cell.New(cs, cell.Config{CellID: "cell-a", Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	pool := testPool()
	step := testStep("step-0000001")

	if err := c.StartStep(ctx, pool, "host-1", step); err != nil {
		t.Fatalf("StartStep: %v", err)
	}

	pod, err := cs.CoreV1().Pods(testNamespace).Get(ctx, "step-0000001", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if pod.Spec.NodeName != "host-1" {
		t.Fatalf("NodeName = %q, want host-1", pod.Spec.NodeName)
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("RestartPolicy = %v, want Never", pod.Spec.RestartPolicy)
	}
	if len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Image != "buildflow/step:v1" {
		t.Fatalf("containers = %+v", pod.Spec.Containers)
	}
	if got := pod.Labels[cell.LabelStep]; got != "step-0000001" {
		t.Fatalf("step label = %q", got)
	}
	if got := pod.Labels[cell.LabelTenant]; got != "acme" {
		t.Fatalf("tenant label = %q", got)
	}
	if got := pod.Labels[cell.LabelContract]; got != "RESTARTABLE" {
		t.Fatalf("contract label = %q", got)
	}
	cpu := pod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]
	if cpu.MilliValue() != 1000 {
		t.Fatalf("cpu request = %v, want 1000m", cpu.String())
	}
	mem := pod.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory]
	if mem.Value() != 2048*1024*1024 {
		t.Fatalf("memory limit = %v, want 2048Mi", mem.String())
	}

	var roundTripped core.Step
	if err := json.Unmarshal([]byte(pod.Annotations[cell.AnnotationStepJSON]), &roundTripped); err != nil {
		t.Fatalf("unmarshal step-json: %v", err)
	}
	if roundTripped.ID != step.ID || roundTripped.Repo != step.Repo {
		t.Fatalf("round-tripped step = %+v, want %+v", roundTripped, step)
	}
}

func TestStartStepDuplicateErrors(t *testing.T) {
	cs := fake.NewClientset()
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	step := testStep("step-0000002")
	if err := c.StartStep(ctx, testPool(), "host-1", step); err != nil {
		t.Fatalf("first StartStep: %v", err)
	}
	if err := c.StartStep(ctx, testPool(), "host-1", step); err == nil {
		t.Fatal("expected duplicate StartStep to error")
	}
}

// stubView is a minimal contracts.PlacementView for building test receipts.
type stubView struct{ hosts map[core.HostID][]core.Step }

func (v stubView) StepsOn(h core.HostID) []core.Step { return v.hosts[h] }
func (v stubView) HostExists(h core.HostID) bool     { _, ok := v.hosts[h]; return ok }

// stubBudget is a minimal contracts.BudgetView for building test receipts.
type stubBudget map[core.StepID]int

func (b stubBudget) RemainingRequeues(s core.StepID) int { return b[s] }

// mintPreemptReceipt authorizes and redeems a PreemptStep ticket for step on
// host through a real contracts.Guard, exactly as the brain would.
func mintPreemptReceipt(t *testing.T, host core.HostID, step core.Step) *contracts.Receipt {
	t.Helper()
	clk := clock.NewVirtual(time.Unix(0, 0))
	view := stubView{hosts: map[core.HostID][]core.Step{host: {step}}}
	budget := stubBudget{step.ID: 1}
	g := contracts.NewGuard(clk, view, budget, recorder.Nop{}, contracts.Capabilities{Checkpoint: false})
	tk, err := g.AuthorizePreemption(host, step)
	if err != nil {
		t.Fatalf("AuthorizePreemption: %v", err)
	}
	r, err := g.Redeem(tk)
	if err != nil {
		t.Fatalf("Redeem: %v", err)
	}
	return r
}

func TestPreemptRefusesNilReceiptWithoutTouchingAPIServer(t *testing.T) {
	cs := fake.NewClientset()
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	step := testStep("step-0000003")
	if err := c.StartStep(ctx, testPool(), "host-1", step); err != nil {
		t.Fatalf("StartStep: %v", err)
	}
	cs.ClearActions()

	if err := c.Preempt(ctx, testPool(), "host-1", step.ID, nil); err == nil {
		t.Fatal("expected Preempt with nil receipt to error")
	}
	if n := len(cs.Actions()); n != 0 {
		t.Fatalf("Preempt with nil receipt made %d apiserver call(s), want 0: %+v", n, cs.Actions())
	}
	if _, err := cs.CoreV1().Pods(testNamespace).Get(ctx, "step-0000003", metav1.GetOptions{}); err != nil {
		t.Fatalf("pod should still exist: %v", err)
	}
}

func TestPreemptDeletesWithValidReceipt(t *testing.T) {
	cs := fake.NewClientset()
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	step := testStep("step-0000004")
	if err := c.StartStep(ctx, testPool(), "host-1", step); err != nil {
		t.Fatalf("StartStep: %v", err)
	}
	r := mintPreemptReceipt(t, "host-1", step)

	if err := c.Preempt(ctx, testPool(), "host-1", step.ID, r); err != nil {
		t.Fatalf("Preempt: %v", err)
	}
	if _, err := cs.CoreV1().Pods(testNamespace).Get(ctx, "step-0000004", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("pod should be gone, get returned: %v", err)
	}

	// A receipt is single-spend: reusing it must refuse (N2), and no second
	// delete call should reach the apiserver.
	cs.ClearActions()
	if err := c.Preempt(ctx, testPool(), "host-1", step.ID, r); err == nil {
		t.Fatal("expected reused receipt to be refused")
	}
	if n := len(cs.Actions()); n != 0 {
		t.Fatalf("reused receipt made %d apiserver call(s), want 0", n)
	}
}

func TestTaintAddAndRemove(t *testing.T) {
	cs := fake.NewClientset(testNode("host-1", testPool(), true))
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()

	if err := c.Taint(ctx, testPool(), "host-1", true); err != nil {
		t.Fatalf("Taint on: %v", err)
	}
	node, err := cs.CoreV1().Nodes().Get(ctx, "host-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get node: %v", err)
	}
	if !hasTaint(node, cell.TaintDraining) {
		t.Fatalf("node should carry draining taint: %+v", node.Spec.Taints)
	}

	// Idempotent: applying again must not duplicate the taint.
	if err := c.Taint(ctx, testPool(), "host-1", true); err != nil {
		t.Fatalf("Taint on again: %v", err)
	}
	node, _ = cs.CoreV1().Nodes().Get(ctx, "host-1", metav1.GetOptions{})
	if n := countTaint(node, cell.TaintDraining); n != 1 {
		t.Fatalf("draining taint count = %d, want 1", n)
	}

	if err := c.Taint(ctx, testPool(), "host-1", false); err != nil {
		t.Fatalf("Taint off: %v", err)
	}
	node, _ = cs.CoreV1().Nodes().Get(ctx, "host-1", metav1.GetOptions{})
	if hasTaint(node, cell.TaintDraining) {
		t.Fatalf("node should not carry draining taint: %+v", node.Spec.Taints)
	}
}

func hasTaint(n *corev1.Node, key string) bool { return countTaint(n, key) > 0 }

func countTaint(n *corev1.Node, key string) int {
	c := 0
	for _, t := range n.Spec.Taints {
		if t.Key == key {
			c++
		}
	}
	return c
}

func TestNodeReadyEmitsHostJoinedExactlyOnce(t *testing.T) {
	pool := testPool()
	cs := fake.NewClientset(testNode("host-1", pool, true))
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()

	evs := pollEvents(t, c, 1, 5*time.Second)
	if len(evs) != 1 || evs[0].Kind != controller.CellHostJoined || evs[0].Host != "host-1" || evs[0].Pool != pool {
		t.Fatalf("unexpected events: %+v", evs)
	}

	// A resync-driven Update of an already-Ready node must not re-emit.
	node, err := cs.CoreV1().Nodes().Get(ctx, "host-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get node: %v", err)
	}
	node.Labels["buildflow.dev/touch"] = "1"
	if _, err := cs.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update node: %v", err)
	}
	assertNoMoreEvents(t, c, 300*time.Millisecond)
}

func TestNodeDeletedEmitsHostLeftOnlyAfterJoin(t *testing.T) {
	pool := testPool()
	// host-2 starts NotReady: it must never join, so deleting it must never
	// emit CellHostLeft either.
	cs := fake.NewClientset(testNode("host-1", pool, true), testNode("host-2", pool, false))
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()

	joined := pollEvents(t, c, 1, 5*time.Second)
	if len(joined) != 1 || joined[0].Host != "host-1" {
		t.Fatalf("unexpected join events: %+v", joined)
	}

	if err := cs.CoreV1().Nodes().Delete(ctx, "host-2", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete host-2: %v", err)
	}
	assertNoMoreEvents(t, c, 300*time.Millisecond)

	if err := cs.CoreV1().Nodes().Delete(ctx, "host-1", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete host-1: %v", err)
	}
	left := pollEvents(t, c, 1, 5*time.Second)
	if len(left) != 1 || left[0].Kind != controller.CellHostLeft || left[0].Host != "host-1" {
		t.Fatalf("unexpected events: %+v", left)
	}
}

func TestPodSucceededEmitsStepFinishedOnce(t *testing.T) {
	pool := testPool()
	cs := fake.NewClientset(testNode("host-1", pool, true))
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	pollEvents(t, c, 1, 5*time.Second) // drain the host-joined event

	step := testStep("step-0000005")
	if err := c.StartStep(ctx, pool, "host-1", step); err != nil {
		t.Fatalf("StartStep: %v", err)
	}
	pod, err := cs.CoreV1().Pods(testNamespace).Get(ctx, "step-0000005", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	pod.Status.Phase = corev1.PodSucceeded
	if _, err := cs.CoreV1().Pods(testNamespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}

	evs := pollEvents(t, c, 1, 5*time.Second)
	if len(evs) != 1 || evs[0].Kind != controller.CellStepFinished || evs[0].Step != "step-0000005" ||
		!evs[0].Passed || evs[0].Host != "host-1" || evs[0].Pool != pool {
		t.Fatalf("unexpected events: %+v", evs)
	}

	// A resync-driven repeat update of the same terminal status must not
	// re-emit.
	pod, _ = cs.CoreV1().Pods(testNamespace).Get(ctx, "step-0000005", metav1.GetOptions{})
	pod.Labels["buildflow.dev/touch"] = "1"
	if _, err := cs.CoreV1().Pods(testNamespace).Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update pod: %v", err)
	}
	assertNoMoreEvents(t, c, 300*time.Millisecond)
}

func TestPodFailedEmitsStepFinishedFailed(t *testing.T) {
	pool := testPool()
	cs := fake.NewClientset(testNode("host-1", pool, true))
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	pollEvents(t, c, 1, 5*time.Second) // drain the host-joined event

	step := testStep("step-0000006")
	if err := c.StartStep(ctx, pool, "host-1", step); err != nil {
		t.Fatalf("StartStep: %v", err)
	}
	pod, err := cs.CoreV1().Pods(testNamespace).Get(ctx, "step-0000006", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	pod.Status.Phase = corev1.PodFailed
	if _, err := cs.CoreV1().Pods(testNamespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}

	evs := pollEvents(t, c, 1, 5*time.Second)
	if len(evs) != 1 || evs[0].Kind != controller.CellStepFinished || evs[0].Passed {
		t.Fatalf("unexpected events: %+v", evs)
	}
}

func TestPreemptDoesNotEmitStepFinished(t *testing.T) {
	pool := testPool()
	cs := fake.NewClientset(testNode("host-1", pool, true))
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	pollEvents(t, c, 1, 5*time.Second) // drain the host-joined event

	step := testStep("step-0000007")
	if err := c.StartStep(ctx, pool, "host-1", step); err != nil {
		t.Fatalf("StartStep: %v", err)
	}
	r := mintPreemptReceipt(t, "host-1", step)
	if err := c.Preempt(ctx, pool, "host-1", step.ID, r); err != nil {
		t.Fatalf("Preempt: %v", err)
	}
	// mirrors internal/sim/simcell: a preempted step is not re-announced as
	// finished by the cell adapter (the brain initiated it and already knows).
	assertNoMoreEvents(t, c, 300*time.Millisecond)
}

func TestSnapshotCellReconstructsSteps(t *testing.T) {
	pool := testPool()
	cs := fake.NewClientset(testNode("host-1", pool, true))
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	pollEvents(t, c, 1, 5*time.Second) // wait for host-1 to be observed joined

	stepA := testStep("step-0000010")
	stepB := testStep("step-0000009")
	if err := c.StartStep(ctx, pool, "host-1", stepA); err != nil {
		t.Fatalf("StartStep a: %v", err)
	}
	if err := c.StartStep(ctx, pool, "host-1", stepB); err != nil {
		t.Fatalf("StartStep b: %v", err)
	}
	if err := c.Taint(ctx, pool, "host-1", true); err != nil {
		t.Fatalf("Taint: %v", err)
	}

	// Pods were created directly against the fake clientset (not via the
	// informer's own watch-driven path in this test), so give the pod
	// informer a moment to observe them before asserting on cache state.
	deadline := time.Now().Add(5 * time.Second)
	var snap []controller.CellHostSnapshot
	for time.Now().Before(deadline) {
		snap = c.SnapshotCell()
		if len(snap) == 1 && len(snap[0].Steps) == 2 && snap[0].Tainted {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if len(snap) != 1 {
		t.Fatalf("snapshot hosts = %d, want 1: %+v", len(snap), snap)
	}
	h := snap[0]
	if h.Host != "host-1" || h.Pool != pool || !h.Tainted {
		t.Fatalf("unexpected host snapshot: %+v", h)
	}
	if len(h.Steps) != 2 {
		t.Fatalf("steps = %d, want 2: %+v", len(h.Steps), h.Steps)
	}
	// Steps must come back sorted by ID: "step-0000009" < "step-0000010".
	if h.Steps[0].ID != "step-0000009" || h.Steps[1].ID != "step-0000010" {
		t.Fatalf("steps not sorted: %+v", h.Steps)
	}
	if h.Steps[0].Repo != stepB.Repo || h.Steps[0].Tenant != stepB.Tenant {
		t.Fatalf("reconstructed step lost fields: %+v", h.Steps[0])
	}
}

func TestSnapshotCellExcludesFinishedSteps(t *testing.T) {
	pool := testPool()
	cs := fake.NewClientset(testNode("host-1", pool, true))
	c, err := cell.New(cs, cell.Config{Namespace: testNamespace}, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer c.Close()
	pollEvents(t, c, 1, 5*time.Second) // wait for host-1 to be observed joined

	step := testStep("step-0000011")
	if err := c.StartStep(ctx, pool, "host-1", step); err != nil {
		t.Fatalf("StartStep: %v", err)
	}
	pod, err := cs.CoreV1().Pods(testNamespace).Get(ctx, "step-0000011", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	pod.Status.Phase = corev1.PodSucceeded
	if _, err := cs.CoreV1().Pods(testNamespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	pollEvents(t, c, 1, 5*time.Second) // wait for the finish event to land in the informer cache

	// The pod object still exists (nothing deleted it), but a step that
	// already finished is not "running" for recovery purposes (mirrors
	// internal/sim/simcell.SnapshotCell, whose map drops a sandbox on
	// finish) — so it must not appear in the snapshot.
	deadline := time.Now().Add(2 * time.Second)
	var snap []controller.CellHostSnapshot
	for time.Now().Before(deadline) {
		snap = c.SnapshotCell()
		time.Sleep(10 * time.Millisecond)
	}
	if len(snap) != 1 || len(snap[0].Steps) != 0 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
}
