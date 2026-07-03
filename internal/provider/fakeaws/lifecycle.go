package fakeaws

import "time"

// launchInstanceLocked creates a new instance in "pending" state and
// schedules its transition to "running" after the server's configured boot
// latency (immediately, if the latency is zero). Caller must hold s.mu.
//
// Boot latency is modeled with time.AfterFunc, not Buildflow's virtual
// clock: see the package doc comment for why that is the correct choice
// here rather than an N9 violation.
func (s *Server) launchInstanceLocked(instanceType, az string, spot bool, tags map[string]string, asgName string) *instance {
	id := s.nextInstanceID()
	t := make(map[string]string, len(tags))
	for k, v := range tags {
		t[k] = v
	}
	inst := &instance{
		id:           id,
		instanceType: instanceType,
		az:           az,
		state:        StatePending,
		tags:         t,
		launchTime:   s.now(),
		spot:         spot,
		asgName:      asgName,
	}
	s.w.instances[id] = inst
	s.w.launched++
	if asgName != "" {
		if g, ok := s.w.asgs[asgName]; ok {
			g.instances = append(g.instances, id)
		}
	}
	s.scheduleBootLocked(inst)
	return inst
}

// scheduleBootLocked arranges inst's pending-to-running transition. Caller
// must hold s.mu.
func (s *Server) scheduleBootLocked(inst *instance) {
	if s.bootLatency <= 0 {
		inst.state = StateRunning
		return
	}
	id := inst.id
	latency := s.bootLatency
	time.AfterFunc(latency, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if cur, ok := s.w.instances[id]; ok && cur.state == StatePending {
			cur.state = StateRunning
		}
	})
}

// markTerminatedLocked transitions inst to "terminated" and credits the
// server-wide terminated counter exactly once. Caller must hold s.mu.
func (s *Server) markTerminatedLocked(inst *instance) {
	if inst.state == StateTerminated {
		return
	}
	inst.state = StateTerminated
	s.w.terminated++
}
