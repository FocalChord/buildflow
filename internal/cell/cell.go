package cell

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// defaultNamespace is used when Config.Namespace is empty.
const defaultNamespace = "buildflow"

// resyncPeriod is the informer factory's periodic full resync. It exists to
// heal missed watch events, not to drive control logic (N9: no clock
// hides in here — a resync only re-delivers state the apiserver already
// holds, through the same handlers as a live watch event).
const resyncPeriod = 30 * time.Second

// Config configures a Cell for one cell of the federation (F8).
type Config struct {
	// CellID identifies which cell this adapter serves; it is stamped onto
	// every core.PoolKey a Cell reports (nodes report their own pool via
	// labels, so CellID here is used only where a value is needed before
	// any node has joined, e.g. logging).
	CellID core.CellID
	// Namespace is the kube namespace all managed pods live in. Defaults to
	// "buildflow" if empty.
	Namespace string
}

// Cell implements controller.CellPort and controller.CellSnapshotter on
// client-go, backed by a shared informer factory watching this cell's
// nodes and Buildflow-managed pods.
//
// A Cell is safe for concurrent use: StartStep/Taint/Preempt/Events/
// SnapshotCell may be called from any goroutine, and informer callbacks run
// on client-go's own goroutines. Internal state is guarded by mu.
type Cell struct {
	clientset kubernetes.Interface
	id        core.CellID
	namespace string
	log       *slog.Logger

	factory      informers.SharedInformerFactory
	nodeInformer cache.SharedIndexInformer
	podInformer  cache.SharedIndexInformer
	nodeLister   corev1listers.NodeLister
	podLister    corev1listers.PodLister

	stop     chan struct{}
	stopOnce sync.Once

	mu sync.Mutex
	// queue holds CellEvents emitted by informer callbacks since the last
	// Events call, in delivery order (I6 defense in depth: single mutex,
	// single append point).
	queue []controller.CellEvent
	// joined records hosts a CellHostJoined has already fired for, so a
	// node resync or repeated Ready transition never double-emits.
	joined map[core.HostID]bool
	// hostPools remembers each known host's PoolKey (read from its node
	// labels) so pod-finish events, which carry no pool label of their
	// own, can still report the right pool.
	hostPools map[core.HostID]core.PoolKey
	// finished records steps a CellStepFinished has already fired for, so
	// a pod update resync never double-emits.
	finished map[core.StepID]struct{}
}

// New builds a Cell over an already-constructed kubernetes.Interface — the
// real clientset in production (see NewFromRESTConfig), a fake clientset in
// unit tests. It registers node and pod informer handlers but does not
// start watching the apiserver; call Start to begin.
//
// log defaults to slog.Default() if nil.
func New(clientset kubernetes.Interface, cfg Config, log *slog.Logger) (*Cell, error) {
	if clientset == nil {
		return nil, fmt.Errorf("cell: New: clientset is nil")
	}
	ns := cfg.Namespace
	if ns == "" {
		ns = defaultNamespace
	}
	if log == nil {
		log = slog.Default()
	}

	c := &Cell{
		clientset: clientset,
		id:        cfg.CellID,
		namespace: ns,
		log:       log,
		stop:      make(chan struct{}),
		joined:    make(map[core.HostID]bool),
		hostPools: make(map[core.HostID]core.PoolKey),
		finished:  make(map[core.StepID]struct{}),
	}

	// Both node and pod informers are scoped to LabelManaged=true; nodes are
	// cluster-scoped so WithNamespace has no effect on them, while pods are
	// additionally confined to Namespace (mirrors internal/provider/aws's
	// tag:buildflow:managed=true DescribeInstances filter: a shared cluster
	// never leaks unrelated objects into this package's view of the world).
	c.factory = informers.NewSharedInformerFactoryWithOptions(clientset, resyncPeriod,
		informers.WithNamespace(ns),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = LabelManaged + "=true"
		}),
	)
	c.nodeInformer = c.factory.Core().V1().Nodes().Informer()
	c.podInformer = c.factory.Core().V1().Pods().Informer()
	c.nodeLister = c.factory.Core().V1().Nodes().Lister()
	c.podLister = c.factory.Core().V1().Pods().Lister()

	if _, err := c.nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.onNodeAddOrUpdate,
		UpdateFunc: func(_, newObj any) { c.onNodeAddOrUpdate(newObj) },
		DeleteFunc: c.onNodeDelete,
	}); err != nil {
		return nil, fmt.Errorf("cell: register node handler: %w", err)
	}
	if _, err := c.podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.onPodAddOrUpdate,
		UpdateFunc: func(_, newObj any) { c.onPodAddOrUpdate(newObj) },
		DeleteFunc: c.onPodDelete,
	}); err != nil {
		return nil, fmt.Errorf("cell: register pod handler: %w", err)
	}

	return c, nil
}

// NewFromRESTConfig builds a real Kubernetes clientset from rc and wraps it
// in a Cell. This is the production constructor; test code that wants a
// fake apiserver calls New directly with a fake clientset.
func NewFromRESTConfig(rc *rest.Config, cfg Config, log *slog.Logger) (*Cell, error) {
	clientset, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, fmt.Errorf("cell: build clientset: %w", err)
	}
	return New(clientset, cfg, log)
}

// Start begins the informer factory's watches against the apiserver and
// blocks until the node and pod caches complete their initial sync or ctx
// is done, whichever comes first. The watches themselves keep running,
// delivering to Events' queue, until Close is called or the process exits —
// decoupling "how long to wait for the first sync" from "how long to keep
// watching" lets callers bound startup without tearing down long-lived
// watches when that startup context is later cancelled.
func (c *Cell) Start(ctx context.Context) error {
	c.factory.Start(c.stop)
	if !cache.WaitForCacheSync(ctx.Done(), c.nodeInformer.HasSynced, c.podInformer.HasSynced) {
		return fmt.Errorf("cell: informer cache sync: %w", ctx.Err())
	}
	return nil
}

// Close stops the informer factory's watches. Safe to call more than once;
// only the first call has effect.
func (c *Cell) Close() {
	c.stopOnce.Do(func() { close(c.stop) })
}
