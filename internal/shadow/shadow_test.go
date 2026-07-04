package shadow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
	"github.com/buildflow-dev/buildflow/internal/shadow"
)

const (
	ns        = "00000000-0000-1000-8000-000000000000"
	taintKey  = "atlassian.com/escalator"
	nodeGroup = "customer=kata"
)

func shadowConfig() *config.Config {
	return &config.Config{
		Version: 1,
		Cells:   []config.CellSpec{{Name: "f7qt", Weight: 1}},
		Classes: map[core.QoSClass]config.ClassPolicy{
			core.ClassInteractive: {SLOP95TimeToStart: config.Duration(2 * time.Minute), Posture: config.PostureBalanced},
		},
		Pools: []config.PoolSpec{{
			Tier: core.Tier4x, Arch: core.ArchAMD64, Lane: core.LaneOnDemand, SlotsPerHost: 4,
			Fallback: []config.FallbackRung{{InstanceType: "m6id.metal", Zone: "us-east-1a"}},
		}},
		Tenancy: config.Tenancy{BurstCredits: 100, RefillPerMinute: 50},
		Shadow: &config.ShadowSpec{
			Namespaces:    []string{ns},
			StepNameLabel: "pipelines/stepName",
			NodeGroups: []config.ShadowNodeGroup{{
				Selector: nodeGroup, Tier: core.Tier4x, Arch: core.ArchAMD64,
				Lane: core.LaneOnDemand, ASG: "f7qt-kata-cicd-awsmp",
			}},
		},
	}
}

func kataNode(name string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"customer": "kata"}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		}},
	}
}

func stepPod(name, stepName string, memGi int) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: ns,
			Labels:            map[string]string{"pipelines/stepName": stepName},
			CreationTimestamp: metav1.Now(),
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "step",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse(fmt.Sprintf("%dGi", memGi)),
			}},
		}}},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
}

type harness struct {
	t    *testing.T
	kube *fake.Clientset
	// testMutations counts kube writes the TEST itself performed (world
	// setup and incumbent simulation); the no-mutation assertion is that
	// the fake saw exactly these and not one more.
	testMutations int
	clk           *clock.Virtual
	brain         *controller.Brain
	cell          *shadow.Cell
	cloud         *shadow.Cloud
	rec           *recorder.Stream
	buf           *bytes.Buffer
	pool          core.PoolKey
	ctx           context.Context
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{t: t}
	h.kube = fake.NewClientset()
	h.clk = clock.NewVirtual(time.Date(2026, 7, 3, 13, 58, 0, 0, time.UTC))
	h.buf = &bytes.Buffer{}
	h.rec = recorder.NewStream(h.clk, h.buf)
	intents := shadow.NewIntentLog(h.clk, h.rec)
	h.cloud = shadow.NewCloud(intents)
	cfg := shadowConfig()
	quiet := slog.New(slog.DiscardHandler)
	h.brain = controller.New(h.clk, h.rec, cfg, h.cloud, controller.Options{Logger: quiet})
	h.pool = core.PoolKey{Cell: "f7qt", Tier: core.Tier4x, Arch: core.ArchAMD64, Lane: core.LaneOnDemand}

	cell, err := shadow.NewCell(h.kube, "f7qt", *cfg.Shadow,
		map[core.PoolKey]int{h.pool: 4}, h.rec, intents, quiet)
	if err != nil {
		t.Fatal(err)
	}
	h.cell = cell
	cell.OnStepArrival = func(s core.Step) {
		if err := h.brain.Submit(s); err != nil {
			t.Errorf("submit: %v", err)
		}
	}
	h.brain.RegisterCell("f7qt", cell)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	t.Cleanup(cell.Close)
	h.ctx = ctx
	return h
}

// tickUntil runs control rounds (advancing virtual time per round) until
// cond holds; informer delivery is asynchronous, hence the polling shape.
func (h *harness) tickUntil(what string, advance time.Duration, cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		h.clk.Advance(advance)
		if err := h.brain.Tick(h.ctx); err != nil {
			h.t.Fatalf("tick: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatalf("timed out waiting for %s", what)
}

func (h *harness) ledger() string {
	h.t.Helper()
	if err := h.rec.Flush(); err != nil {
		h.t.Fatal(err)
	}
	return h.buf.String()
}

// TestShadowEndToEnd is the point of shadow mode: the full control loop
// runs — adoption, demand ingest, placement, drains, the terminate path
// through the N2 guard, incumbent observation — and the Kubernetes API
// sees nothing but reads.
func TestShadowEndToEnd(t *testing.T) {
	h := newHarness(t)
	nodes := []string{"ip-10-28-237-190", "ip-10-28-237-191", "ip-10-28-237-192"}
	for _, n := range nodes {
		h.testMutations++
		if _, err := h.kube.CoreV1().Nodes().Create(h.ctx, kataNode(n), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []*corev1.Pod{stepPod("bbci-abc123", "unit tests", 14), stepPod("bbci-def456", "deploy to prod", 3)} {
		h.testMutations++
		if _, err := h.kube.CoreV1().Pods(ns).Create(h.ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.cell.Start(h.ctx); err != nil {
		t.Fatal(err)
	}

	// --- adoption + placement ---
	h.tickUntil("fleet adoption", 5*time.Second, func() bool {
		return h.brain.Book().Running(h.pool) == 3
	})
	h.tickUntil("shadow placements", 5*time.Second, func() bool {
		return strings.Count(h.ledger(), `"action":"start-step"`) >= 2
	})

	// Tier and contract mapping landed in the demand ledger records:
	// 14Gi → 4x RESTARTABLE; "deploy to prod" → PROTECTED (inferred).
	var sawUnit, sawDeploy bool
	for _, rec := range mustRecords(t, h.ledger()) {
		if rec.Kind != recorder.KindDemandArrival {
			continue
		}
		var p struct {
			Step core.Step `json:"step"`
		}
		if err := json.Unmarshal(rec.Payload, &p); err != nil {
			continue
		}
		switch p.Step.Name {
		case "unit tests":
			sawUnit = true
			if p.Step.Tier != core.Tier4x || p.Step.Contract != core.RESTARTABLE {
				t.Fatalf("unit tests mapped to %s/%s, want 4x/RESTARTABLE", p.Step.Tier, p.Step.Contract)
			}
		case "deploy to prod":
			sawDeploy = true
			if p.Step.Contract != core.PROTECTED {
				t.Fatalf("deploy step contract = %s, want PROTECTED (§4.4 inference)", p.Step.Contract)
			}
		}
	}
	if !sawUnit || !sawDeploy {
		t.Fatal("demand records missing observed pods")
	}

	// --- real completions flow back ---
	for _, name := range []string{"bbci-abc123", "bbci-def456"} {
		pod, err := h.kube.CoreV1().Pods(ns).Get(h.ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		now := metav1.Now()
		pod.Status.Phase = corev1.PodRunning
		pod.Status.StartTime = &now
		h.testMutations++
		if _, err := h.kube.CoreV1().Pods(ns).UpdateStatus(h.ctx, pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		pod.Status.Phase = corev1.PodSucceeded
		h.testMutations++
		if _, err := h.kube.CoreV1().Pods(ns).UpdateStatus(h.ctx, pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	h.tickUntil("steps finished", 5*time.Second, func() bool {
		return h.brain.OpenSteps() == 0
	})

	// --- the incumbent thrashes a node; shadow mode only watches ---
	node2 := nodes[2]
	for range 3 {
		flipTaint(t, h, node2, true)
		flipTaint(t, h, node2, false)
	}
	h.tickUntil("escalator churn observed", time.Second, func() bool {
		l := h.ledger()
		return strings.Count(l, `"event":"escalator-taint"`) >= 3 &&
			strings.Count(l, `"event":"escalator-untaint"`) >= 3
	})

	// --- surplus drain: taint intents, then a guarded terminate intent ---
	h.tickUntil("would-be drain taints", time.Minute, func() bool {
		return strings.Contains(h.ledger(), `"action":"taint"`)
	})
	h.tickUntil("would-be termination", time.Minute, func() bool {
		return strings.Contains(h.ledger(), `"action":"terminate-host"`)
	})
	// The world is untouched: all three nodes still exist...
	list, err := h.kube.CoreV1().Nodes().List(h.ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 3 {
		t.Fatalf("shadow mode changed the fleet: %d nodes, want 3", len(list.Items))
	}
	// ...and the "terminated" host re-adopts because reality re-asserts it.
	h.tickUntil("re-adoption after shadow terminate", 5*time.Second, func() bool {
		return h.brain.Book().Running(h.pool) == 3
	})

	// --- a node actually dies (incumbent scaled in) ---
	h.testMutations++
	if err := h.kube.CoreV1().Nodes().Delete(h.ctx, nodes[0], metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	h.tickUntil("node deletion observed", time.Second, func() bool {
		return strings.Contains(h.ledger(), `"event":"node-deleted"`)
	})

	// --- THE guarantee: every mutating verb the fake ever saw came from
	// this test's own world/incumbent simulation, not from shadow mode ---
	mutations := 0
	for _, action := range h.kube.Actions() {
		switch action.GetVerb() {
		case "list", "watch", "get":
		default:
			mutations++
		}
	}
	if mutations != h.testMutations {
		t.Fatalf("fake saw %d mutating calls but the test performed %d — shadow mode mutated the cluster (N5)",
			mutations, h.testMutations)
	}
	if h.cloud.SuppressedMutations() == 0 || h.cell.SuppressedMutations() == 0 {
		t.Fatal("no mutations were suppressed — the loop did not exercise actuation")
	}

	// --- the analyzer tells the story from the same ledger ---
	a, err := shadow.Analyze(strings.NewReader(h.ledger()))
	if err != nil {
		t.Fatal(err)
	}
	if a.IncumbentTaints < 3 || a.IncumbentUntaints < 3 {
		t.Fatalf("analyzer missed incumbent churn: %+v", a)
	}
	if a.WouldPlacements < 2 || a.WouldTaints < 1 || a.WouldTerminations < 1 {
		t.Fatalf("analyzer missed shadow intents: %+v", a)
	}
	if a.RealStarts < 2 || a.ShadowStarts < 2 {
		t.Fatalf("analyzer missed start samples: real=%d shadow=%d", a.RealStarts, a.ShadowStarts)
	}
	if a.NodesDeleted != 1 || a.NodesJoined < 3 {
		t.Fatalf("analyzer fleet turnover wrong: %+v", a)
	}
	found := false
	for _, nc := range a.TopChurn {
		if nc.Node == node2 && nc.IncumbentTaints >= 3 && nc.IncumbentUntaints >= 3 {
			found = true
		}
	}
	if !found {
		t.Fatalf("churn table missing the thrashed node: %+v", a.TopChurn)
	}
	var out bytes.Buffer
	a.Render(&out)
	for _, want := range []string{"Buildflow would have", "The incumbent (Escalator) actually", "zero actions were taken"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("rendered analysis missing %q:\n%s", want, out.String())
		}
	}
}

func flipTaint(t *testing.T, h *harness, name string, on bool) {
	t.Helper()
	node, err := h.kube.CoreV1().Nodes().Get(h.ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if on {
		node.Spec.Taints = []corev1.Taint{{Key: taintKey, Value: "1751500000", Effect: corev1.TaintEffectNoSchedule}}
	} else {
		node.Spec.Taints = nil
	}
	h.testMutations++
	if _, err := h.kube.CoreV1().Nodes().Update(h.ctx, node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	// Wait until the taint diff lands in the ledger so consecutive flips
	// are not coalesced by informer compression.
	event := `"event":"escalator-taint"`
	if !on {
		event = `"event":"escalator-untaint"`
	}
	wantCount := strings.Count(h.ledger(), event) + 1
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Count(h.ledger(), event) >= wantCount {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("taint flip (%s on=%v) never observed", name, on)
}

func mustRecords(t *testing.T, ledger string) []recorder.Record {
	t.Helper()
	recs, err := recorder.NewReader(strings.NewReader(ledger)).All()
	if err != nil {
		t.Fatal(err)
	}
	return recs
}
