//go:build e2e_kwok

// Package kwok is Buildflow's real-apiserver integration gate for
// internal/cell (goal.md E2E-B; DR-0003 "process topology for E2E-B and v1
// deployments"). Every behavior internal/cell's fake-clientset unit tests
// prove is re-proven here against a genuine kube-apiserver — provisioned by
// kwokctl, exercised through the identical controller.CellPort methods the
// brain calls in production: real informers, a real watch stream, a real
// taint update, a real pod delete.
//
// This gate requires kwokctl and kwok v0.8.0 on PATH (installed at
// /opt/homebrew/bin in this environment). It never skips: a missing
// kwokctl is a hard test failure, because this is the one place the
// client-go write/watch path is actually exercised end to end rather than
// against a fake.
package kwok

import (
	"context"
	"io"
	"log/slog"
	"os/exec"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/buildflow-dev/buildflow/internal/cell"
	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

const (
	clusterName = "buildflow-test"
	namespace   = "buildflow"
	nodeName    = "i-kwok-1"
)

func testPool() core.PoolKey {
	return core.PoolKey{Cell: "cell-a", Tier: core.Tier1x, Arch: core.ArchARM64, Lane: core.LaneOnDemand}
}

func testStep(id string, contract core.Contract) core.Step {
	return core.Step{
		ID:       core.StepID(id),
		Tenant:   "acme",
		Repo:     "acme/widgets",
		Name:     "build",
		Tier:     core.Tier1x,
		Arch:     core.ArchARM64,
		Class:    core.ClassInteractive,
		Contract: contract,
		Timeout:  time.Hour,
		Requests: core.Resources{MilliCPU: 500, MemoryMiB: 512},
	}
}

// TestCellAgainstKwok drives internal/cell.Cell through its whole
// controller.CellPort/CellSnapshotter surface against a real kwokctl
// cluster: node join, pinned pod creation, run-to-completion, taint
// add/remove, N2-gated preemption, recovery snapshot, and host loss.
func TestCellAgainstKwok(t *testing.T) {
	requireKwokctl(t)

	createCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	runKwokctl(createCtx, t, "create", "cluster", "--name", clusterName, "--runtime", "binary", "--wait", "5m")
	t.Cleanup(func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(delCtx, "kwokctl", "delete", "cluster", "--name", clusterName)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Logf("cleanup: kwokctl delete cluster: %v\n%s", err, out)
		}
	})

	rc := restConfigFor(t, clusterName)
	clientset, err := kubernetes.NewForConfig(rc)
	if err != nil {
		t.Fatalf("build clientset: %v", err)
	}

	ctx := context.Background()
	pool := testPool()

	if _, err := clientset.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: namespace},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	createKwokNode(ctx, t, clientset, nodeName, pool)

	c, err := cell.New(clientset, cell.Config{CellID: pool.Cell, Namespace: namespace}, testLogger())
	if err != nil {
		t.Fatalf("cell.New: %v", err)
	}
	startCtx, startCancel := context.WithTimeout(ctx, 30*time.Second)
	defer startCancel()
	if err := c.Start(startCtx); err != nil {
		t.Fatalf("cell.Start: %v", err)
	}
	t.Cleanup(c.Close)

	sink := newEventSink(c)
	t.Cleanup(sink.stop)

	t.Run("host joins", func(t *testing.T) {
		waitForEvent(t, sink, 60*time.Second, func(e controller.CellEvent) bool {
			return e.Kind == controller.CellHostJoined && e.Host == core.HostID(nodeName) && e.Pool == pool
		})
	})

	stepA := testStep("step-0000001", core.RESTARTABLE)
	t.Run("start step pins pod to host", func(t *testing.T) {
		if err := c.StartStep(ctx, pool, core.HostID(nodeName), stepA); err != nil {
			t.Fatalf("StartStep: %v", err)
		}
		pod, err := clientset.CoreV1().Pods(namespace).Get(ctx, "step-0000001", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get pod: %v", err)
		}
		if pod.Spec.NodeName != nodeName {
			t.Fatalf("pod NodeName = %q, want %q", pod.Spec.NodeName, nodeName)
		}
	})

	t.Run("run to completion emits step-finished", func(t *testing.T) {
		waitForPodPhase(ctx, t, clientset, "step-0000001", corev1.PodRunning, 30*time.Second)
		patchPodPhase(ctx, t, clientset, "step-0000001", corev1.PodSucceeded)
		waitForEvent(t, sink, 60*time.Second, func(e controller.CellEvent) bool {
			return e.Kind == controller.CellStepFinished && e.Step == stepA.ID &&
				e.Passed && e.Host == core.HostID(nodeName) && e.Pool == pool
		})
	})

	t.Run("taint on then off", func(t *testing.T) {
		if err := c.Taint(ctx, pool, core.HostID(nodeName), true); err != nil {
			t.Fatalf("Taint on: %v", err)
		}
		node := getNode(ctx, t, clientset, nodeName)
		if !hasDrainingTaint(node) {
			t.Fatalf("node missing draining taint: %+v", node.Spec.Taints)
		}
		if err := c.Taint(ctx, pool, core.HostID(nodeName), false); err != nil {
			t.Fatalf("Taint off: %v", err)
		}
		node = getNode(ctx, t, clientset, nodeName)
		if hasDrainingTaint(node) {
			t.Fatalf("node still carries draining taint: %+v", node.Spec.Taints)
		}
	})

	stepB := testStep("step-0000002", core.RESTARTABLE)
	t.Run("preempt refuses nil receipt then succeeds with a valid one", func(t *testing.T) {
		if err := c.StartStep(ctx, pool, core.HostID(nodeName), stepB); err != nil {
			t.Fatalf("StartStep: %v", err)
		}
		waitForPodPhase(ctx, t, clientset, "step-0000002", corev1.PodRunning, 30*time.Second)

		if err := c.Preempt(ctx, pool, core.HostID(nodeName), stepB.ID, nil); err == nil {
			t.Fatal("expected nil-receipt Preempt to error")
		}
		if _, err := clientset.CoreV1().Pods(namespace).Get(ctx, "step-0000002", metav1.GetOptions{}); err != nil {
			t.Fatalf("pod should still exist after refused preempt: %v", err)
		}

		r := mintPreemptReceipt(t, core.HostID(nodeName), stepB)
		if err := c.Preempt(ctx, pool, core.HostID(nodeName), stepB.ID, r); err != nil {
			t.Fatalf("Preempt with valid receipt: %v", err)
		}
		if err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 30*time.Second, true,
			func(ctx context.Context) (bool, error) {
				_, err := clientset.CoreV1().Pods(namespace).Get(ctx, "step-0000002", metav1.GetOptions{})
				return apierrors.IsNotFound(err), nil
			}); err != nil {
			t.Fatalf("pod for step-0000002 was never deleted: %v", err)
		}
	})

	t.Run("snapshot reflects remaining state", func(t *testing.T) {
		var snap []controller.CellHostSnapshot
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			snap = c.SnapshotCell()
			if len(snap) == 1 {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if len(snap) != 1 {
			t.Fatalf("snapshot hosts = %d, want 1: %+v", len(snap), snap)
		}
		h := snap[0]
		if h.Host != core.HostID(nodeName) || h.Pool != pool {
			t.Fatalf("unexpected host snapshot: %+v", h)
		}
		// stepA succeeded (excluded from "running") and stepB was preempted
		// (deleted): no steps should remain on the host.
		if len(h.Steps) != 0 {
			t.Fatalf("unexpected remaining steps: %+v", h.Steps)
		}
	})

	t.Run("node deletion emits host-left", func(t *testing.T) {
		if err := clientset.CoreV1().Nodes().Delete(ctx, nodeName, metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete node: %v", err)
		}
		waitForEvent(t, sink, 60*time.Second, func(e controller.CellEvent) bool {
			return e.Kind == controller.CellHostLeft && e.Host == core.HostID(nodeName)
		})
	})
}

// requireKwokctl fails the test outright (never skips) if kwokctl is not on
// PATH — this gate exists precisely to exercise the real binary.
func requireKwokctl(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("kwokctl"); err != nil {
		t.Fatalf("kwokctl not found on PATH: %v — install kwokctl v0.8.0+ to run this gate (see Makefile target test-kwok)", err)
	}
	if _, err := exec.LookPath("kwok"); err != nil {
		t.Fatalf("kwok not found on PATH: %v — install kwok v0.8.0+ to run this gate", err)
	}
}

// runKwokctl runs kwokctl with args, failing the test with combined
// output on error (kwokctl logs its own progress to stderr as JSON lines,
// which is worth surfacing on failure).
func runKwokctl(ctx context.Context, t *testing.T, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, "kwokctl", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("kwokctl %v: %v\n%s", args, err, out)
	}
}

// restConfigFor loads a *rest.Config from `kwokctl get kubeconfig`'s
// stdout for the named cluster.
func restConfigFor(t *testing.T, name string) *rest.Config {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "kwokctl", "get", "kubeconfig", "--name", name)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("kwokctl get kubeconfig: %v", err)
	}
	rc, err := clientcmd.RESTConfigFromKubeConfig(out)
	if err != nil {
		t.Fatalf("parse kubeconfig: %v", err)
	}
	return rc
}

// testLogger returns a slog.Logger that discards output, keeping test logs
// focused on t.Log/t.Fatalf.
func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// createKwokNode creates a kwok-managed fake node carrying Buildflow's pool
// labels and a modest capacity, then waits for kwok's node controller to
// heartbeat it Ready.
func createKwokNode(ctx context.Context, t *testing.T, clientset kubernetes.Interface, name string, pool core.PoolKey) {
	t.Helper()
	labels := cell.PoolToLabels(pool)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Annotations: map[string]string{"kwok.x-k8s.io/node": "fake"},
			Labels:      labels,
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("8"),
				corev1.ResourceMemory: resource.MustParse("32Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("8"),
				corev1.ResourceMemory: resource.MustParse("32Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
		},
	}
	if _, err := clientset.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create node %s: %v", name, err)
	}
	if err := wait.PollUntilContextTimeout(ctx, time.Second, 60*time.Second, true,
		func(ctx context.Context) (bool, error) {
			got, err := clientset.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return false, err
			}
			for _, c := range got.Status.Conditions {
				if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
					return true, nil
				}
			}
			return false, nil
		}); err != nil {
		t.Fatalf("kwok never reported node %s Ready: %v", name, err)
	}
}

// waitForPodPhase blocks until pod name reaches phase or timeout elapses.
func waitForPodPhase(ctx context.Context, t *testing.T, clientset kubernetes.Interface, name string, phase corev1.PodPhase, timeout time.Duration) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, timeout, true,
		func(ctx context.Context) (bool, error) {
			pod, err := clientset.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return false, err
			}
			return pod.Status.Phase == phase, nil
		}); err != nil {
		t.Fatalf("pod %s never reached phase %s: %v", name, phase, err)
	}
}

// patchPodPhase sets pod name's status phase via the status subresource,
// simulating the run-to-completion physics internal/buildflow's worldsim
// binary applies against real pods in E2E-B.
func patchPodPhase(ctx context.Context, t *testing.T, clientset kubernetes.Interface, name string, phase corev1.PodPhase) {
	t.Helper()
	pod, err := clientset.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod %s: %v", name, err)
	}
	pod.Status.Phase = phase
	if _, err := clientset.CoreV1().Pods(namespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update pod %s status to %s: %v", name, phase, err)
	}
}

// getNode fetches node name, failing the test on error.
func getNode(ctx context.Context, t *testing.T, clientset kubernetes.Interface, name string) *corev1.Node {
	t.Helper()
	node, err := clientset.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get node %s: %v", name, err)
	}
	return node
}

// hasDrainingTaint reports whether node carries cell.TaintDraining. This
// package cannot see internal/cell's own unexported helper of the same
// name, so it keeps a copy — a one-line duplication in exchange for not
// exporting an implementation detail from the production package.
func hasDrainingTaint(node *corev1.Node) bool {
	for _, taint := range node.Spec.Taints {
		if taint.Key == cell.TaintDraining {
			return true
		}
	}
	return false
}

// mintPreemptReceipt authorizes and redeems a PreemptStep ticket for step on
// host through a real contracts.Guard with a one-host, one-step stub
// PlacementView and a budget of 1 — exactly the shape the brain's guard
// would present.
func mintPreemptReceipt(t *testing.T, host core.HostID, step core.Step) *contracts.Receipt {
	t.Helper()
	clk := clock.NewVirtual(time.Unix(0, 0))
	view := stubPlacementView{hosts: map[core.HostID][]core.Step{host: {step}}}
	budget := stubBudgetView{step.ID: 1}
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

// stubPlacementView is a minimal contracts.PlacementView for building test
// receipts against known, fixed placement.
type stubPlacementView struct{ hosts map[core.HostID][]core.Step }

func (v stubPlacementView) StepsOn(h core.HostID) []core.Step { return v.hosts[h] }
func (v stubPlacementView) HostExists(h core.HostID) bool     { _, ok := v.hosts[h]; return ok }

// stubBudgetView is a minimal contracts.BudgetView for building test receipts.
type stubBudgetView map[core.StepID]int

func (b stubBudgetView) RemainingRequeues(s core.StepID) int { return b[s] }

// eventSink continuously drains a Cell's Events since Cell.Events is a
// once-only queue drain: a background poller accumulates everything so
// later assertions can inspect history without racing a live watch.
type eventSink struct {
	mu     sync.Mutex
	events []controller.CellEvent
	stopCh chan struct{}
	doneCh chan struct{}
}

func newEventSink(c *cell.Cell) *eventSink {
	s := &eventSink{stopCh: make(chan struct{}), doneCh: make(chan struct{})}
	go func() {
		defer close(s.doneCh)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case <-ticker.C:
				evs, err := c.Events(context.Background())
				if err != nil || len(evs) == 0 {
					continue
				}
				s.mu.Lock()
				s.events = append(s.events, evs...)
				s.mu.Unlock()
			}
		}
	}()
	return s
}

func (s *eventSink) stop() {
	close(s.stopCh)
	<-s.doneCh
}

func (s *eventSink) snapshot() []controller.CellEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]controller.CellEvent, len(s.events))
	copy(out, s.events)
	return out
}

// waitForEvent blocks until some event accumulated by sink satisfies pred,
// or timeout elapses.
func waitForEvent(t *testing.T, sink *eventSink, timeout time.Duration, pred func(controller.CellEvent) bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, e := range sink.snapshot() {
			if pred(e) {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for matching event; observed: %+v", timeout, sink.snapshot())
}
