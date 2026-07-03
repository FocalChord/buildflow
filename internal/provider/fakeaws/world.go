package fakeaws

import (
	"sort"
	"time"
)

// InstanceState is a simulated EC2 instance's lifecycle state name, mirrored
// exactly from the real API's instance-state-name vocabulary.
type InstanceState string

// The instance states this server models.
const (
	StatePending      InstanceState = "pending"
	StateRunning      InstanceState = "running"
	StateShuttingDown InstanceState = "shutting-down"
	StateTerminated   InstanceState = "terminated"
	StateStopping     InstanceState = "stopping"
	StateStopped      InstanceState = "stopped"
)

// stateCode returns the numeric state code the real API pairs with each
// state name (EC2 InstanceState.Code).
func stateCode(s InstanceState) int {
	switch s {
	case StatePending:
		return 0
	case StateRunning:
		return 16
	case StateShuttingDown:
		return 32
	case StateTerminated:
		return 48
	case StateStopping:
		return 64
	case StateStopped:
		return 80
	default:
		return -1
	}
}

// Spot instance termination stateReason code, used when a spot instance is
// reclaimed.
const stateReasonSpotReclaimed = "Server.SpotInstanceTermination"

// instance is the server's internal, mutable record of one simulated EC2
// instance. Callers outside this package never see *instance directly; they
// see the exported, copy-safe Instance snapshot returned by Instances().
type instance struct {
	id              string
	instanceType    string
	az              string
	state           InstanceState
	tags            map[string]string
	launchTime      time.Time
	spot            bool
	stateReasonCode string
	stateReasonMsg  string
	asgName         string // "" if not a member of any Auto Scaling group
	protected       bool   // Auto Scaling ProtectedFromScaleIn
}

// Instance is a read-only snapshot of a simulated EC2 instance, safe to
// retain and inspect after the call that produced it returns: it shares no
// mutable state with the server.
type Instance struct {
	ID                   string
	InstanceType         string
	AvailabilityZone     string
	State                InstanceState
	Tags                 map[string]string
	LaunchTime           time.Time
	Spot                 bool
	StateReasonCode      string
	AutoScalingGroup     string
	ProtectedFromScaleIn bool
}

// snapshot copies i into an exported, independent Instance value.
func (i *instance) snapshot() Instance {
	tags := make(map[string]string, len(i.tags))
	for k, v := range i.tags {
		tags[k] = v
	}
	return Instance{
		ID:                   i.id,
		InstanceType:         i.instanceType,
		AvailabilityZone:     i.az,
		State:                i.state,
		Tags:                 tags,
		LaunchTime:           i.launchTime,
		Spot:                 i.spot,
		StateReasonCode:      i.stateReasonCode,
		AutoScalingGroup:     i.asgName,
		ProtectedFromScaleIn: i.protected,
	}
}

// autoScalingGroup is the server's internal, mutable record of one
// simulated Auto Scaling group.
type autoScalingGroup struct {
	name    string
	minSize int
	maxSize int
	desired int
	azs     []string
	// instanceType is the group's launch instance type. Real Auto Scaling
	// groups derive this from a LaunchTemplate/LaunchConfiguration
	// reference; see Server.SetGroupInstanceType for why this fake accepts
	// it out of band instead of modeling launch templates.
	instanceType     string
	newInstProtected bool
	instances        []string // instance IDs, insertion order, for deterministic fan-out
	createdAt        time.Time
}

// liveInstanceIDs returns g's member instance IDs whose instance record
// still exists and has not reached "terminated", in membership order.
func (g *autoScalingGroup) liveInstanceIDs(w *world) []string {
	ids := make([]string, 0, len(g.instances))
	for _, id := range g.instances {
		if inst, ok := w.instances[id]; ok && inst.state != StateTerminated {
			ids = append(ids, id)
		}
	}
	return ids
}

// world holds all mutable simulator state. It is embedded in Server and
// guarded by Server.mu; nothing here is safe for concurrent use on its own.
type world struct {
	instances map[string]*instance
	asgs      map[string]*autoScalingGroup

	// ice records active InsufficientInstanceCapacity faults. A zero-value
	// az key ("") means "all AZs" (ICEAll).
	ice map[iceKey]bool

	// throttleRemaining[action] is the number of remaining calls to action
	// that should fail with a throttling error.
	throttleRemaining map[string]int

	callCounts map[string]int
	launched   int
	terminated int

	instanceSeq uint64
	fleetSeq    uint64
	requestSeq  uint64
	activitySeq uint64
}

// iceKey identifies one (instance type, availability zone) fault target.
type iceKey struct {
	instanceType string
	az           string
}

func newWorld() *world {
	return &world{
		instances:         make(map[string]*instance),
		asgs:              make(map[string]*autoScalingGroup),
		ice:               make(map[iceKey]bool),
		throttleRemaining: make(map[string]int),
		callCounts:        make(map[string]int),
	}
}

// iceActive reports whether launches of instanceType in az are currently
// blocked by a scripted ICE fault, honoring both the exact-AZ form
// (SetICE) and the all-AZ form (ICEAll).
func (w *world) iceActive(instanceType, az string) bool {
	return w.ice[iceKey{instanceType, az}] || w.ice[iceKey{instanceType, ""}]
}

// sortedInstanceIDs returns every known instance ID in a deterministic
// order.
func (w *world) sortedInstanceIDs() []string {
	ids := make([]string, 0, len(w.instances))
	for id := range w.instances {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
