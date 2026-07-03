// Package fakeaws — see doc.go for the package-level overview.
package fakeaws

import (
	"fmt"
	"net/http/httptest"
	"sync"
	"time"
)

// defaultBootLatency is how long a freshly launched instance stays in
// "pending" before transitioning to "running" unless overridden by
// SetBootLatency or WithBootLatency.
const defaultBootLatency = 50 * time.Millisecond

// Server is an in-process fake of the AWS EC2 and Auto Scaling APIs. The
// zero value is not usable; construct one with New. All exported methods
// are safe for concurrent use: a single mutex guards every field, since
// contract tests script faults from the test goroutine while an
// httptest.Server serves SDK client requests concurrently on others.
type Server struct {
	mu sync.Mutex
	w  *world

	now         func() time.Time
	bootLatency time.Duration

	// partialFillLimit caps the number of instances a single CreateFleet
	// call may launch, server-wide. 0 means unlimited.
	partialFillLimit int

	httpSrv *httptest.Server
}

// Option configures a Server at construction time.
type Option func(*Server)

// WithClock overrides the time source used for timestamps such as
// LaunchTime. The default is time.Now.
func WithClock(now func() time.Time) Option {
	return func(s *Server) { s.now = now }
}

// WithBootLatency sets the initial pending-to-running boot latency. The
// default is 50ms; tests wanting synchronous transitions should pass 0.
func WithBootLatency(d time.Duration) Option {
	return func(s *Server) { s.bootLatency = d }
}

// New returns a fresh, empty Server. It holds no package-level state: every
// call produces an independent simulated AWS account.
func New(opts ...Option) *Server {
	s := &Server{
		w:           newWorld(),
		now:         time.Now,
		bootLatency: defaultBootLatency,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Start wraps the server's Handler in an httptest.Server and starts it.
// Callers must call Close when done. Start is a convenience for tests that
// don't need direct access to the httptest.Server; construct one manually
// around Handler() for finer control.
func (s *Server) Start() {
	s.httpSrv = httptest.NewServer(s.Handler())
}

// URL returns the base URL of the running server started by Start. It
// panics if Start has not been called.
func (s *Server) URL() string {
	if s.httpSrv == nil {
		panic("fakeaws: URL called before Start")
	}
	return s.httpSrv.URL
}

// Close shuts down the httptest.Server started by Start. It is a no-op if
// Start was never called.
func (s *Server) Close() {
	if s.httpSrv != nil {
		s.httpSrv.Close()
	}
}

// --- fault scripting API ---

// SetICE activates or deactivates an InsufficientInstanceCapacity fault for
// the exact (instanceType, az) pair. While active, any launch attempt for
// that pair — via CreateFleet overrides or Auto Scaling group growth —
// fails with InsufficientInstanceCapacity for that pair only.
func (s *Server) SetICE(instanceType, az string, active bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setICELocked(instanceType, az, active)
}

// ICEAll activates or deactivates an InsufficientInstanceCapacity fault for
// instanceType across every availability zone.
func (s *Server) ICEAll(instanceType string, active bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setICELocked(instanceType, "", active)
}

func (s *Server) setICELocked(instanceType, az string, active bool) {
	k := iceKey{instanceType, az}
	if active {
		s.w.ice[k] = true
	} else {
		delete(s.w.ice, k)
	}
}

// SetPartialFillLimit caps the number of instances any single CreateFleet
// call may launch, server-wide. 0 (the default) means unlimited.
func (s *Server) SetPartialFillLimit(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.partialFillLimit = n
}

// ThrottleNext arranges for the next n calls whose Action form value equals
// action to fail with a throttling error: EC2-family actions get HTTP 503
// with code RequestLimitExceeded, Auto Scaling-family actions get code
// Throttling. The action name must be one of the Action values this server
// recognizes (e.g. "CreateFleet", "SetDesiredCapacity").
func (s *Server) ThrottleNext(action string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.w.throttleRemaining[action] = n
}

// SetBootLatency changes how long newly launched instances stay in
// "pending" before transitioning to "running". Existing in-flight
// transitions already scheduled keep their original latency.
func (s *Server) SetBootLatency(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bootLatency = d
}

// ReclaimSpot transitions the named spot instances, if currently running,
// straight to "terminated" with stateReason code
// Server.SpotInstanceTermination, simulating an AWS spot reclamation.
// Non-spot or non-running instances named are left untouched.
func (s *Server) ReclaimSpot(ids ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		s.reclaimOneLocked(id)
	}
}

// ReclaimAllSpot reclaims every currently running spot instance.
func (s *Server) ReclaimAllSpot() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.w.sortedInstanceIDs() {
		s.reclaimOneLocked(id)
	}
}

func (s *Server) reclaimOneLocked(id string) {
	inst, ok := s.w.instances[id]
	if !ok || !inst.spot || inst.state != StateRunning {
		return
	}
	inst.stateReasonCode = stateReasonSpotReclaimed
	inst.stateReasonMsg = "Instance marked for termination by Spot service, since the associated Spot Instance request was terminated"
	s.markTerminatedLocked(inst)
}

// SetGroupInstanceType records the instance type an Auto Scaling group
// launches. This is a deliberate scope cut: real Auto Scaling groups derive
// their launch instance type from a LaunchTemplate/LaunchConfiguration
// reference, and this fake does not implement launch-template CRUD (out of
// scope for the contract-test surface it needs to serve). It still accepts
// and stores the wire-compatible LaunchTemplate.LaunchTemplateName /
// LaunchTemplateId field from CreateAutoScalingGroup requests so real client
// code stays unmodified, but treats that value as an opaque identifier;
// tests call this Go-level setter to attach an actual instance type after
// creating the group, exactly the way they'd otherwise have to pre-create a
// launch template.
func (s *Server) SetGroupInstanceType(groupName, instanceType string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if g, ok := s.w.asgs[groupName]; ok {
		g.instanceType = instanceType
	}
}

// --- introspection API ---

// Launched returns the total number of instances ever launched by this
// server, across all CreateFleet and Auto Scaling growth calls.
func (s *Server) Launched() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.launched
}

// Terminated returns the total number of instances ever terminated by this
// server (via TerminateInstances, TerminateInstanceInAutoScalingGroup,
// Auto Scaling shrink, or spot reclamation).
func (s *Server) Terminated() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.terminated
}

// CallCount returns how many requests this server has received with the
// given Action form value.
func (s *Server) CallCount(action string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.callCounts[action]
}

// Instances returns a snapshot of every instance the server currently
// knows about, in a deterministic (ID-sorted) order. Each Instance is an
// independent copy; mutating it has no effect on the server.
func (s *Server) Instances() []Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := s.w.sortedInstanceIDs()
	out := make([]Instance, 0, len(ids))
	for _, id := range ids {
		out = append(out, s.w.instances[id].snapshot())
	}
	return out
}

// --- ID generation (monotonic, deterministic given call order) ---

func (s *Server) nextInstanceID() string {
	s.w.instanceSeq++
	return fmt.Sprintf("i-%08x", s.w.instanceSeq)
}

func (s *Server) nextFleetID() string {
	s.w.fleetSeq++
	return fmt.Sprintf("fleet-%08x", s.w.fleetSeq)
}

func (s *Server) nextRequestID() string {
	s.w.requestSeq++
	return fmt.Sprintf("req-%08x", s.w.requestSeq)
}

func (s *Server) nextActivityID() string {
	s.w.activitySeq++
	return fmt.Sprintf("activity-%08x", s.w.activitySeq)
}
