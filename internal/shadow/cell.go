package shadow

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/FocalChord/buildflow/internal/config"
	"github.com/FocalChord/buildflow/internal/contracts"
	"github.com/FocalChord/buildflow/internal/controller"
	"github.com/FocalChord/buildflow/internal/core"
	"github.com/FocalChord/buildflow/internal/recorder"
)

// defaultIncumbentTaint is Escalator's drain taint (its taint→drain→delete
// lifecycle is the incumbent behavior shadow mode compares against).
const defaultIncumbentTaint = "atlassian.com/escalator"

// resyncPeriod heals missed watch events; it drives no control logic.
const resyncPeriod = 30 * time.Second

type compiledGroup struct {
	selector labels.Selector
	pool     core.PoolKey
	asg      string
}

// Cell implements controller.CellPort and controller.CellSnapshotter in
// shadow mode: the world is read through real informers over an incumbent
// fleet's nodes and workload pods; every actuation records an intent and
// mutates nothing. The Kubernetes client is used exclusively for
// list/watch — the no-mutation guarantee is tested against the fake
// clientset's action log.
type Cell struct {
	log     *slog.Logger
	rec     recorder.Recorder
	intents *IntentLog
	kube    kubernetes.Interface

	cellID    core.CellID
	spec      config.ShadowSpec
	groups    []compiledGroup
	slots     map[core.PoolKey]int
	tierBase  resource.Quantity
	taintKey  string
	nodeInf   cache.SharedIndexInformer
	podInfs   []cache.SharedIndexInformer
	factories []interface{ Shutdown() }
	stop      chan struct{}
	stopOnce  sync.Once

	// OnStepArrival receives each newly observed workload pod as a step —
	// the daemon wires it to Brain.Submit. Set before Start.
	OnStepArrival func(core.Step)

	mu        sync.Mutex
	queue     []controller.CellEvent
	nodePools map[core.HostID]core.PoolKey // live matched nodes
	joined    map[core.HostID]bool
	escTaint  map[core.HostID]bool // incumbent taint presence, for diffing
	assigned  map[core.StepID]core.HostID
	stepOf    map[core.StepID]core.Step
	podSeen   map[string]bool
	podRun    map[string]bool
	podDone   map[string]bool
	// suppressed counts would-be kube mutations, mirroring Cloud.
	suppressed int
	// taints counts would-be taint/untaint drain markers (Escalator-comparable churn).
	taints int
}

// NewCell wires the shadow cell. slots maps each pool to its configured
// slots_per_host; cellID is the federation cell being shadowed.
func NewCell(kube kubernetes.Interface, cellID core.CellID, spec config.ShadowSpec,
	slots map[core.PoolKey]int, rec recorder.Recorder, intents *IntentLog, log *slog.Logger) (*Cell, error) {
	if log == nil {
		log = slog.Default()
	}
	c := &Cell{
		log: log, rec: rec, intents: intents, kube: kube,
		cellID: cellID, spec: spec, slots: slots,
		taintKey:  spec.IncumbentTaintKey,
		nodePools: make(map[core.HostID]core.PoolKey),
		joined:    make(map[core.HostID]bool),
		escTaint:  make(map[core.HostID]bool),
		assigned:  make(map[core.StepID]core.HostID),
		stepOf:    make(map[core.StepID]core.Step),
		podSeen:   make(map[string]bool),
		podRun:    make(map[string]bool),
		podDone:   make(map[string]bool),
		stop:      make(chan struct{}),
	}
	if c.taintKey == "" {
		c.taintKey = defaultIncumbentTaint
	}
	base := spec.TierMemoryBase
	if base == "" {
		base = "4Gi"
	}
	q, err := resource.ParseQuantity(base)
	if err != nil {
		return nil, fmt.Errorf("shadow: tier_memory_base %q: %w", base, err)
	}
	c.tierBase = q
	for i, g := range spec.NodeGroups {
		sel, err := labels.Parse(g.Selector)
		if err != nil {
			return nil, fmt.Errorf("shadow: node_groups[%d].selector %q: %w", i, g.Selector, err)
		}
		c.groups = append(c.groups, compiledGroup{
			selector: sel,
			pool:     core.PoolKey{Cell: cellID, Tier: g.Tier, Arch: g.Arch, Lane: g.Lane},
			asg:      g.ASG,
		})
	}

	// Node informer: all nodes, matched per group in the handler (multiple
	// selectors can't share one server-side filter).
	nodeFactory := informers.NewSharedInformerFactory(kube, resyncPeriod)
	c.nodeInf = nodeFactory.Core().V1().Nodes().Informer()
	if _, err := c.nodeInf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { c.onNode(obj) },
		UpdateFunc: func(_, obj any) { c.onNode(obj) },
		DeleteFunc: func(obj any) { c.onNodeDelete(obj) },
	}); err != nil {
		return nil, fmt.Errorf("shadow: node handler: %w", err)
	}
	c.factories = append(c.factories, nodeFactory)

	// One namespaced pod informer per watched namespace (the demand signal).
	for _, ns := range spec.Namespaces {
		f := informers.NewSharedInformerFactoryWithOptions(kube, resyncPeriod, informers.WithNamespace(ns))
		pi := f.Core().V1().Pods().Informer()
		if _, err := pi.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    func(obj any) { c.onPod(obj) },
			UpdateFunc: func(_, obj any) { c.onPod(obj) },
			DeleteFunc: func(obj any) { c.onPodDelete(obj) },
		}); err != nil {
			return nil, fmt.Errorf("shadow: pod handler (%s): %w", ns, err)
		}
		c.podInfs = append(c.podInfs, pi)
		c.factories = append(c.factories, f)
	}
	return c, nil
}

// Start begins watching and blocks until the initial cache sync (bounded
// by ctx).
func (c *Cell) Start(ctx context.Context) error {
	go c.nodeInf.Run(c.stop)
	for _, pi := range c.podInfs {
		go pi.Run(c.stop)
	}
	synced := make([]cache.InformerSynced, 0, 1+len(c.podInfs))
	synced = append(synced, c.nodeInf.HasSynced)
	for _, pi := range c.podInfs {
		synced = append(synced, pi.HasSynced)
	}
	if !cache.WaitForCacheSync(ctx.Done(), synced...) {
		return fmt.Errorf("shadow: informer caches did not sync")
	}
	return nil
}

// Close stops the informers.
func (c *Cell) Close() { c.stopOnce.Do(func() { close(c.stop) }) }

func (c *Cell) groupFor(node *corev1.Node) (compiledGroup, bool) {
	ls := labels.Set(node.Labels)
	for _, g := range c.groups {
		if g.selector.Matches(ls) {
			return g, true
		}
	}
	return compiledGroup{}, false
}

func nodeReady(node *corev1.Node) bool {
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (c *Cell) onNode(obj any) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return
	}
	g, matched := c.groupFor(node)
	if !matched {
		return
	}
	host := core.HostID(node.Name)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodePools[host] = g.pool
	if nodeReady(node) && !c.joined[host] {
		c.joined[host] = true
		c.queue = append(c.queue, controller.CellEvent{Kind: controller.CellHostJoined, Pool: g.pool, Host: host})
		c.rec.Record(recorder.KindShadowObserved, Observation{Event: "node-joined", Node: node.Name,
			Detail: map[string]any{"pool": g.pool.String(), "asg": g.asg}})
	}
	// Diff the incumbent's drain taint: this is Escalator acting.
	tainted := false
	for _, t := range node.Spec.Taints {
		if t.Key == c.taintKey {
			tainted = true
			break
		}
	}
	if tainted != c.escTaint[host] {
		c.escTaint[host] = tainted
		event := "escalator-taint"
		if !tainted {
			event = "escalator-untaint"
		}
		c.rec.Record(recorder.KindShadowObserved, Observation{Event: event, Node: node.Name})
	}
}

func (c *Cell) onNodeDelete(obj any) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		if tomb, ok2 := obj.(cache.DeletedFinalStateUnknown); ok2 {
			node, ok = tomb.Obj.(*corev1.Node)
		}
		if !ok {
			return
		}
	}
	host := core.HostID(node.Name)
	c.mu.Lock()
	defer c.mu.Unlock()
	pool, matched := c.nodePools[host]
	if !matched {
		return
	}
	delete(c.nodePools, host)
	delete(c.joined, host)
	delete(c.escTaint, host)
	c.queue = append(c.queue, controller.CellEvent{Kind: controller.CellHostLeft, Pool: pool, Host: host})
	c.rec.Record(recorder.KindShadowObserved, Observation{Event: "node-deleted", Node: node.Name})
}

// onPod turns workload pods into demand and real completions into events.
func (c *Cell) onPod(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	key := pod.Namespace + "/" + pod.Name
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.podSeen[key] {
		c.podSeen[key] = true
		step := c.stepFromPod(pod)
		c.stepOf[step.ID] = step
		if c.OnStepArrival != nil {
			// Called outside no lock? OnStepArrival → Submit takes the
			// brain's own mutex; no lock ordering cycle with c.mu (brain
			// never calls back into the shadow cell from Submit).
			c.OnStepArrival(step)
		}
	}
	stepID := stepIDForPod(pod)
	switch pod.Status.Phase {
	case corev1.PodRunning:
		if !c.podRun[key] {
			c.podRun[key] = true
			wait := int64(0)
			if pod.Status.StartTime != nil {
				wait = pod.Status.StartTime.Sub(pod.CreationTimestamp.Time).Milliseconds()
			}
			c.rec.Record(recorder.KindShadowObserved, Observation{
				Event: "pod-started", Pod: key, Step: string(stepID), WaitMS: wait,
				Detail: map[string]any{"node": pod.Spec.NodeName},
			})
		}
	case corev1.PodSucceeded, corev1.PodFailed:
		c.finishLocked(key, stepID, pod.Status.Phase == corev1.PodSucceeded)
	}
}

func (c *Cell) onPodDelete(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		if tomb, ok2 := obj.(cache.DeletedFinalStateUnknown); ok2 {
			pod, ok = tomb.Obj.(*corev1.Pod)
		}
		if !ok {
			return
		}
	}
	key := pod.Namespace + "/" + pod.Name
	c.mu.Lock()
	defer c.mu.Unlock()
	// A deleted pod is done, whatever its phase was; count success by the
	// phase we last saw.
	c.finishLocked(key, stepIDForPod(pod), pod.Status.Phase == corev1.PodSucceeded)
}

func (c *Cell) finishLocked(podKey string, stepID core.StepID, passed bool) {
	if c.podDone[podKey] {
		return
	}
	c.podDone[podKey] = true
	c.rec.Record(recorder.KindShadowObserved, Observation{Event: "pod-finished", Pod: podKey, Step: string(stepID)})
	host, placed := c.assigned[stepID]
	if !placed {
		// Not shadow-placed yet: the brain withdraws it from the queue on
		// this event (external completion).
		if step, ok := c.stepOf[stepID]; ok {
			if pool, err := c.poolForStep(step); err == nil {
				c.queue = append(c.queue, controller.CellEvent{Kind: controller.CellStepFinished, Pool: pool, Host: "", Step: stepID, Passed: passed})
			}
		}
		delete(c.stepOf, stepID)
		return
	}
	pool := c.nodePools[host]
	if pool == (core.PoolKey{}) {
		if step, ok := c.stepOf[stepID]; ok {
			pool, _ = c.poolForStepNoErr(step)
		}
	}
	delete(c.assigned, stepID)
	delete(c.stepOf, stepID)
	c.queue = append(c.queue, controller.CellEvent{Kind: controller.CellStepFinished, Pool: pool, Host: host, Step: stepID, Passed: passed})
}

// stepIDForPod derives the stable step identity from a pod.
func stepIDForPod(pod *corev1.Pod) core.StepID {
	return core.StepID(pod.Namespace + "." + pod.Name)
}

// stepFromPod maps a workload pod to a Buildflow step: tier from memory
// requests, contract from the label or inference (§4.4), tenant and step
// name from configured labels.
func (c *Cell) stepFromPod(pod *corev1.Pod) core.Step {
	var mem resource.Quantity
	for _, ctr := range pod.Spec.Containers {
		if q, ok := ctr.Resources.Requests[corev1.ResourceMemory]; ok {
			mem.Add(q)
		}
	}
	tier := c.snapTier(c.tierFor(mem))

	name := pod.Name
	if c.spec.StepNameLabel != "" {
		if v := pod.Labels[c.spec.StepNameLabel]; v != "" {
			name = v
		}
	}
	tenant := core.TenantID("shadow")
	if c.spec.TenantLabel != "" {
		if v := pod.Labels[c.spec.TenantLabel]; v != "" {
			tenant = core.TenantID(v)
		}
	}
	var contract core.Contract
	if c.spec.ContractLabel != "" && pod.Labels[c.spec.ContractLabel] != "" {
		switch strings.ToUpper(pod.Labels[c.spec.ContractLabel]) {
		case "RESTARTABLE":
			contract = contracts.RESTARTABLE
		case "CHECKPOINTABLE":
			contract = contracts.CHECKPOINTABLE
		default:
			contract = contracts.PROTECTED // unknown fails closed
		}
	} else {
		contract = contracts.Infer(contracts.StepMeta{Name: name})
	}
	arch := c.archForTier(tier)
	return core.Step{
		ID:         stepIDForPod(pod),
		Tenant:     tenant,
		Repo:       pod.Namespace,
		Name:       name,
		Tier:       tier,
		Arch:       arch,
		Class:      core.ClassInteractive,
		Contract:   contract,
		EnqueuedAt: pod.CreationTimestamp.Time,
		Timeout:    2 * time.Hour,
	}
}

// tierFor buckets a memory request into 1x/2x/4x/8x by multiples of the base.
func (c *Cell) tierFor(mem resource.Quantity) core.Tier {
	base := c.tierBase.Value()
	if base <= 0 {
		return core.Tier1x
	}
	m := mem.Value()
	switch {
	case m <= base:
		return core.Tier1x
	case m <= 2*base:
		return core.Tier2x
	case m <= 4*base:
		return core.Tier4x
	default:
		return core.Tier8x
	}
}

// snapTier clamps a bucketed tier onto the tiers the shadow node groups
// actually serve: the smallest serving tier that fits, else the largest
// available (a 1x step on a 4x-only fleet shadows into the 4x pool — that
// is where the incumbent runs it too).
func (c *Cell) snapTier(t core.Tier) core.Tier {
	best := core.Tier(0)
	largest := core.Tier(0)
	for _, g := range c.groups {
		if g.pool.Tier > largest {
			largest = g.pool.Tier
		}
		if g.pool.Tier >= t && (best == 0 || g.pool.Tier < best) {
			best = g.pool.Tier
		}
	}
	if best != 0 {
		return best
	}
	if largest != 0 {
		return largest
	}
	return t
}

// archForTier picks the arch of the first shadow group whose pool serves
// the tier (deterministic: groups are in spec order).
func (c *Cell) archForTier(tier core.Tier) core.Arch {
	for _, g := range c.groups {
		if g.pool.Tier == tier {
			return g.pool.Arch
		}
	}
	if len(c.groups) > 0 {
		return c.groups[0].pool.Arch
	}
	return core.ArchAMD64
}

func (c *Cell) poolForStep(s core.Step) (core.PoolKey, error) {
	for _, g := range c.groups {
		if g.pool.Tier == s.Tier && g.pool.Arch == s.Arch {
			return g.pool, nil
		}
	}
	if len(c.groups) > 0 {
		return c.groups[0].pool, nil
	}
	return core.PoolKey{}, fmt.Errorf("shadow: no group for tier %s", s.Tier)
}

func (c *Cell) poolForStepNoErr(s core.Step) (core.PoolKey, bool) {
	p, err := c.poolForStep(s)
	return p, err == nil
}

// StartStep implements controller.CellPort: the placement decision is
// recorded and remembered so the real pod's completion can be attributed
// to the shadow host — no pod is created (N5).
func (c *Cell) StartStep(_ context.Context, pool core.PoolKey, host core.HostID, s core.Step) error {
	c.mu.Lock()
	c.assigned[s.ID] = host
	c.suppressed++
	c.mu.Unlock()
	c.intents.Record(Intent{Action: "start-step", Pool: pool.String(), Host: string(host), Step: string(s.ID)})
	return nil
}

// Taint implements controller.CellPort: the would-be drain marker (the
// direct comparable to Escalator's taint/untaint churn).
func (c *Cell) Taint(_ context.Context, pool core.PoolKey, host core.HostID, on bool) error {
	c.mu.Lock()
	c.suppressed++
	c.taints++
	c.mu.Unlock()
	action := "taint"
	if !on {
		action = "untaint"
	}
	c.intents.Record(Intent{Action: action, Pool: pool.String(), Host: string(host)})
	return nil
}

// Preempt implements controller.CellPort (guard boundary intact, pod
// untouched).
func (c *Cell) Preempt(_ context.Context, pool core.PoolKey, host core.HostID, step core.StepID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.PreemptStep, host); err != nil {
		return err
	}
	c.mu.Lock()
	c.suppressed++
	c.mu.Unlock()
	c.intents.Record(Intent{Action: "preempt-step", Pool: pool.String(), Host: string(host), Step: string(step)})
	return nil
}

// Events implements controller.CellPort: real observations mapped to cell
// events, plus a re-assertion of every live node's join — a host the brain
// "terminated" in shadow re-adopts on the next tick, so the model tracks
// reality instead of its own counterfactuals.
func (c *Cell) Events(context.Context) ([]controller.CellEvent, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.queue
	c.queue = nil
	hosts := make([]core.HostID, 0, len(c.nodePools))
	for h := range c.nodePools {
		if c.joined[h] {
			hosts = append(hosts, h)
		}
	}
	sort.Slice(hosts, func(i, j int) bool { return hosts[i] < hosts[j] })
	for _, h := range hosts {
		out = append(out, controller.CellEvent{Kind: controller.CellHostJoined, Pool: c.nodePools[h], Host: h})
	}
	return out, nil
}

// SnapshotCell implements controller.CellSnapshotter: the live matched
// nodes. Shadow placements are not restored across restarts — the ledger
// replay resubmits unfinished steps and placement re-derives.
func (c *Cell) SnapshotCell() []controller.CellHostSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	hosts := make([]core.HostID, 0, len(c.nodePools))
	for h := range c.nodePools {
		hosts = append(hosts, h)
	}
	sort.Slice(hosts, func(i, j int) bool { return hosts[i] < hosts[j] })
	out := make([]controller.CellHostSnapshot, 0, len(hosts))
	for _, h := range hosts {
		out = append(out, controller.CellHostSnapshot{Pool: c.nodePools[h], Host: h})
	}
	return out
}

// SlotsFor returns the configured slots for a pool (the daemon needs it
// when registering pools).
func (c *Cell) SlotsFor(pool core.PoolKey) int { return c.slots[pool] }

// SuppressedMutations reports how many kube mutations were shadowed.
func (c *Cell) SuppressedMutations() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.suppressed
}

// TaintsShadowed reports would-be taint/untaint markers (drain churn), the
// direct comparable to the incumbent autoscaler's taint/untaint activity.
func (c *Cell) TaintsShadowed() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.taints
}

// Namespaces echoes the watched namespaces (logging/report).
func (c *Cell) Namespaces() []string { return c.spec.Namespaces }

// Interface compliance.
var (
	_ controller.CellPort        = (*Cell)(nil)
	_ controller.CellSnapshotter = (*Cell)(nil)
)
