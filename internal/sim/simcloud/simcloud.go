// Package simcloud is the Wind Tunnel's capacity plane (feature 13,
// SimCloud): a mock provider with scriptable physics — boot-latency
// distributions, insufficient-capacity windows by (instance type × zone),
// partial fills, API throttling, spot reclaim storms, phantom hosts, quota
// walls. Faults are events on a timeline, not hand-crafted mocks (§4.8).
package simcloud

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
	"github.com/buildflow-dev/buildflow/internal/sim/engine"
)

// Physics parameterizes the simulated cloud's behavior.
type Physics struct {
	// APILatency is accept → event visibility.
	APILatency time.Duration
	// BootP50/BootSigma parameterize the lognormal cold-boot time
	// (instance accepted → provider-running).
	BootP50   time.Duration
	BootSigma float64
	// ResumeFactor scales boot time for stopped-host resume (feature 4:
	// the mid-latency tier; Depot's stopped-instance trick).
	ResumeFactor float64
	// PhantomRate is the probability a host boots but never joins (§4.8).
	PhantomRate float64
	// PhantomTimeout is when a phantom is finally reported lost.
	PhantomTimeout time.Duration
	// MaxFillPerOrder caps per-order fills (partial fill physics); 0 = no cap.
	MaxFillPerOrder int
	// Quota caps total live instances; 0 = unlimited.
	Quota int
}

// DefaultPhysics is a plausible EC2-shaped default.
func DefaultPhysics() Physics {
	return Physics{
		APILatency:     2 * time.Second,
		BootP50:        45 * time.Second,
		BootSigma:      0.35,
		ResumeFactor:   0.25,
		PhantomTimeout: 10 * time.Minute,
	}
}

// ICEWindow scripts an insufficient-capacity window for one (type, zone).
type ICEWindow struct {
	InstanceType string
	Zone         string
	From, Until  time.Time
}

// ThrottleWindow scripts API throttling.
type ThrottleWindow struct {
	From, Until time.Time
}

type hostRec struct {
	id    core.HostID
	pool  core.PoolKey
	itype string
	zone  string
	state core.HostState
	spot  bool
}

// Cloud implements controller.CloudPort on the discrete-event engine.
type Cloud struct {
	eng   *engine.Engine
	phys  Physics
	ices  []ICEWindow
	thr   []ThrottleWindow
	hosts map[core.HostID]*hostRec
	queue []controller.CloudEvent
	next  int

	// OnHostRunning is wired to SimCell: called when a host reaches
	// provider-running so the cell can schedule its join.
	OnHostRunning func(pool core.PoolKey, host core.HostID)
	// OnHostGone is wired to SimCell for reclaim/loss (kills sandboxes).
	OnHostGone func(host core.HostID, cause string)
	// OnHostQuiet removes a host from the cell without drama (buildflow
	// stop/terminate of an empty host).
	OnHostQuiet func(host core.HostID)

	// violations counts destructive calls that arrived without a valid
	// receipt — the I1 sensor at the provider boundary.
	violations   int
	launches     []time.Time
	terminations []time.Time
}

// New returns a Cloud on the engine with the given physics.
func New(eng *engine.Engine, phys Physics) *Cloud {
	return &Cloud{eng: eng, phys: phys, hosts: make(map[core.HostID]*hostRec)}
}

// AddICE scripts an insufficient-capacity window.
func (c *Cloud) AddICE(w ICEWindow) { c.ices = append(c.ices, w) }

// AddThrottle scripts a throttling window.
func (c *Cloud) AddThrottle(w ThrottleWindow) { c.thr = append(c.thr, w) }

// Violations reports destructive calls without valid receipts (must be 0, I1).
func (c *Cloud) Violations() int { return c.violations }

// Launches returns the instants of all host launches (I3 churn checks).
func (c *Cloud) Launches() []time.Time { return c.launches }

func (c *Cloud) iceActive(itype, zone string, at time.Time) bool {
	for _, w := range c.ices {
		if w.InstanceType == itype && (w.Zone == zone || w.Zone == "*") &&
			!at.Before(w.From) && at.Before(w.Until) {
			return true
		}
	}
	return false
}

func (c *Cloud) throttled(at time.Time) bool {
	for _, w := range c.thr {
		if !at.Before(w.From) && at.Before(w.Until) {
			return true
		}
	}
	return false
}

func (c *Cloud) liveCount() int {
	n := 0
	for _, h := range c.hosts {
		if h.state != core.HostTerminated && h.state != core.HostStopped {
			n++
		}
	}
	return n
}

// PlaceOrder implements controller.CloudPort with the scripted physics.
func (c *Cloud) PlaceOrder(_ context.Context, o orderbook.Order) error {
	now := c.eng.Now()
	if c.throttled(now) {
		return fmt.Errorf("simcloud: RequestLimitExceeded")
	}
	if c.iceActive(o.Attempt.InstanceType, o.Attempt.Zone, now) {
		c.eng.ScheduleAfter(c.phys.APILatency, "ice-reject", func() {
			c.queue = append(c.queue, controller.CloudEvent{
				Kind: controller.CloudOrderFailed, Pool: o.Pool, Order: o.ID,
				Reason: "InsufficientInstanceCapacity",
			})
		})
		return nil
	}
	fill := o.Quantity
	if c.phys.MaxFillPerOrder > 0 && fill > c.phys.MaxFillPerOrder {
		fill = c.phys.MaxFillPerOrder
	}
	if c.phys.Quota > 0 {
		if room := c.phys.Quota - c.liveCount(); fill > room {
			fill = room
		}
	}
	if fill < 0 {
		fill = 0
	}
	for range fill {
		c.launch(o.Pool, o.ID, o.Attempt)
	}
	if fill < o.Quantity {
		reason := "partial fill"
		if fill == 0 {
			reason = "quota exceeded"
		}
		c.eng.ScheduleAfter(c.phys.APILatency, "partial-reject", func() {
			c.queue = append(c.queue, controller.CloudEvent{
				Kind: controller.CloudOrderFailed, Pool: o.Pool, Order: o.ID, Reason: reason,
			})
		})
	}
	return nil
}

func (c *Cloud) launch(pool core.PoolKey, order core.OrderID, att orderbook.Attempt) {
	c.next++
	h := &hostRec{
		id:    core.HostID(fmt.Sprintf("i-%06d", c.next)),
		pool:  pool,
		itype: att.InstanceType,
		zone:  att.Zone,
		state: core.HostOrdered,
		spot:  pool.Lane == core.LaneSpot,
	}
	c.hosts[h.id] = h
	c.launches = append(c.launches, c.eng.Now())
	c.eng.ScheduleAfter(c.phys.APILatency, "fill", func() {
		c.queue = append(c.queue, controller.CloudEvent{
			Kind: controller.CloudFill, Pool: pool, Order: order, Host: h.id,
		})
	})
	c.scheduleBoot(h, 1.0)
}

func (c *Cloud) scheduleBoot(h *hostRec, factor float64) {
	rng := c.eng.Rand("cloud")
	boot := time.Duration(rng.LogNormal(math.Log(float64(c.phys.BootP50)), c.phys.BootSigma) * factor)
	if boot < time.Second {
		boot = time.Second
	}
	phantom := c.phys.PhantomRate > 0 && rng.Float64() < c.phys.PhantomRate
	c.eng.ScheduleAfter(boot, "boot", func() {
		if h.state == core.HostTerminated || h.state == core.HostStopped {
			return
		}
		h.state = core.HostBooting
		if phantom {
			c.eng.ScheduleAfter(c.phys.PhantomTimeout, "phantom-lost", func() {
				if h.state == core.HostTerminated {
					return
				}
				h.state = core.HostTerminated
				c.queue = append(c.queue, controller.CloudEvent{
					Kind: controller.CloudHostLost, Pool: h.pool, Host: h.id, Reason: "phantom",
				})
			})
			return
		}
		if c.OnHostRunning != nil {
			c.OnHostRunning(h.pool, h.id)
		}
	})
}

// CancelOrder implements controller.CloudPort; the sim has no in-flight
// provider queue beyond scheduled events, so cancellation is a no-op that
// simply stops future fills mattering (the book already released the ask).
func (c *Cloud) CancelOrder(context.Context, core.PoolKey, core.OrderID) error { return nil }

// Terminate implements controller.CloudPort. The receipt is spent here, at
// the destructive boundary — an invalid receipt is counted as an I1
// violation and refused.
func (c *Cloud) Terminate(_ context.Context, pool core.PoolKey, host core.HostID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.TerminateHost, host); err != nil {
		c.violations++
		return fmt.Errorf("simcloud: terminate %s: %w", host, err)
	}
	h, ok := c.hosts[host]
	if !ok {
		return fmt.Errorf("simcloud: unknown host %s", host)
	}
	h.state = core.HostTerminated
	c.terminations = append(c.terminations, c.eng.Now())
	if c.OnHostQuiet != nil {
		c.OnHostQuiet(host)
	}
	_ = pool
	return nil
}

// Stop implements controller.CloudPort (same guard boundary as Terminate).
func (c *Cloud) Stop(_ context.Context, pool core.PoolKey, host core.HostID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.TerminateHost, host); err != nil {
		c.violations++
		return fmt.Errorf("simcloud: stop %s: %w", host, err)
	}
	h, ok := c.hosts[host]
	if !ok {
		return fmt.Errorf("simcloud: unknown host %s", host)
	}
	h.state = core.HostStopped
	if c.OnHostQuiet != nil {
		c.OnHostQuiet(host)
	}
	c.eng.ScheduleAfter(c.phys.APILatency, "stopped", func() {
		c.queue = append(c.queue, controller.CloudEvent{
			Kind: controller.CloudHostStopped, Pool: pool, Host: host,
		})
	})
	return nil
}

// Start implements controller.CloudPort: stopped-host resume, the
// mid-latency claim-ladder rung (feature 4).
func (c *Cloud) Start(_ context.Context, _ core.PoolKey, host core.HostID) error {
	h, ok := c.hosts[host]
	if !ok || h.state != core.HostStopped {
		return fmt.Errorf("simcloud: cannot start %s", host)
	}
	h.state = core.HostOrdered
	c.scheduleBoot(h, c.phys.ResumeFactor)
	return nil
}

// Events implements controller.CloudPort.
func (c *Cloud) Events(context.Context) ([]controller.CloudEvent, error) {
	out := c.queue
	c.queue = nil
	return out, nil
}

// ScheduleReclaim scripts a spot reclaim storm at instant at: fraction of
// then-live spot hosts are taken back (spot_reclaim_storm).
func (c *Cloud) ScheduleReclaim(at time.Time, fraction float64) {
	c.eng.Schedule(at, "spot-reclaim", func() {
		var spot []*hostRec
		for _, h := range c.hosts {
			if h.spot && h.state != core.HostTerminated && h.state != core.HostStopped {
				spot = append(spot, h)
			}
		}
		sort.Slice(spot, func(i, j int) bool { return spot[i].id < spot[j].id })
		n := int(math.Ceil(fraction * float64(len(spot))))
		perm := c.eng.Rand("reclaim").Perm(len(spot))
		for _, idx := range perm[:n] {
			h := spot[idx]
			h.state = core.HostTerminated
			c.queue = append(c.queue, controller.CloudEvent{
				Kind: controller.CloudSpotReclaim, Pool: h.pool, Host: h.id, Reason: "spot reclaim",
			})
			if c.OnHostGone != nil {
				c.OnHostGone(h.id, "reclaim")
			}
		}
	})
}

// SnapshotHosts enumerates live provider state for brain recovery (I5).
func (c *Cloud) SnapshotHosts() []controller.HostRecord {
	ids := make([]core.HostID, 0, len(c.hosts))
	for id := range c.hosts {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var out []controller.HostRecord
	for _, id := range ids {
		h := c.hosts[id]
		if h.state == core.HostTerminated {
			continue
		}
		out = append(out, controller.HostRecord{Pool: h.pool, Host: h.id, State: h.state})
	}
	return out
}

// LiveHosts counts non-terminated, non-stopped hosts (assertions).
func (c *Cloud) LiveHosts() int { return c.liveCount() }

// Terminations returns instants of Buildflow-initiated terminations
// (thrash_lull / cell_failover churn checks).
func (c *Cloud) Terminations() []time.Time {
	out := make([]time.Time, len(c.terminations))
	copy(out, c.terminations)
	return out
}
