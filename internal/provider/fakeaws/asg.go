package fakeaws

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"time"
)

// The wire-format details in this file were verified against the generated
// aws-sdk-go-v2 Auto Scaling client source
// (service/autoscaling@v1.68.1/{serializers,deserializers}.go), not
// guessed. Notable, non-obvious findings baked in here, all differing from
// EC2's ec2query protocol handled in ec2.go:
//
//   - Request lists use ".member.N" (e.g. "AvailabilityZones.member.1"),
//     confirmed generic across every list field in this service.
//   - Success responses wrap their payload in an action-named "*Result"
//     element, and — unlike EC2 — the deserializer for
//     DescribeAutoScalingGroups, SetInstanceProtection, and
//     TerminateInstanceInAutoScalingGroup calls decoder.GetElement on that
//     wrapper and hard-fails if it is absent (CreateAutoScalingGroup and
//     SetDesiredCapacity discard the body entirely and don't care, but this
//     server emits the wrapper for all five uniformly for realism and
//     safety against future SDK versions tightening that check).
//   - Response lists use "<member>" wrappers, not EC2's "<item>".
//   - As with EC2, the SDK reads the request ID from the X-Amzn-Requestid
//     HTTP header on success, not from a body element; error bodies do
//     carry a body-level "RequestId" (mixed case, unlike EC2's all-caps
//     "RequestID").

// autoScalingResponseMetadataXML is the ResponseMetadata sibling every
// Auto Scaling success response carries alongside its "*Result" element.
type autoScalingResponseMetadataXML struct {
	RequestID string `xml:"RequestId"`
}

// timeFormat is the ISO-8601 timestamp format this server emits in Auto
// Scaling and EC2 responses alike.
const timeFormat = "2006-01-02T15:04:05.000Z"

// --- CreateAutoScalingGroup ---

type createASGResponseXML struct {
	XMLName          xml.Name                       `xml:"CreateAutoScalingGroupResponse"`
	Xmlns            string                         `xml:"xmlns,attr"`
	Result           struct{}                       `xml:"CreateAutoScalingGroupResult"`
	ResponseMetadata autoScalingResponseMetadataXML `xml:"ResponseMetadata"`
}

// handleCreateAutoScalingGroup creates a group from AutoScalingGroupName,
// MinSize, MaxSize, DesiredCapacity, and AvailabilityZones.member.N. It
// also accepts (but does not otherwise use) the standard
// LaunchTemplate.LaunchTemplateName/LaunchTemplateId fields for wire
// compatibility with real client code — see Server.SetGroupInstanceType
// for why this fake does not model launch templates itself.
func (s *Server) handleCreateAutoScalingGroup(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	name := f.Get("AutoScalingGroupName")
	minSize, _ := strconv.Atoi(f.Get("MinSize"))
	maxSize, _ := strconv.Atoi(f.Get("MaxSize"))
	desired, _ := strconv.Atoi(f.Get("DesiredCapacity"))
	newProtected, _ := strconv.ParseBool(f.Get("NewInstancesProtectedFromScaleIn"))

	azIndices := f.Indices("AvailabilityZones.member")
	azs := make([]string, 0, len(azIndices))
	for _, i := range azIndices {
		azs = append(azs, f.Get(fmt.Sprintf("AvailabilityZones.member.%d", i)))
	}

	s.w.asgs[name] = &autoScalingGroup{
		name:             name,
		minSize:          minSize,
		maxSize:          maxSize,
		desired:          desired,
		azs:              azs,
		newInstProtected: newProtected,
		createdAt:        s.now(),
	}

	return &createASGResponseXML{
		Xmlns:            asgNamespace,
		ResponseMetadata: autoScalingResponseMetadataXML{RequestID: requestID},
	}, nil
}

// --- DescribeAutoScalingGroups ---

type describeASGResponseXML struct {
	XMLName          xml.Name                       `xml:"DescribeAutoScalingGroupsResponse"`
	Xmlns            string                         `xml:"xmlns,attr"`
	Result           describeASGResultXML           `xml:"DescribeAutoScalingGroupsResult"`
	ResponseMetadata autoScalingResponseMetadataXML `xml:"ResponseMetadata"`
}

type describeASGResultXML struct {
	Groups []asgGroupXML `xml:"AutoScalingGroups>member"`
}

type asgGroupXML struct {
	AutoScalingGroupName             string           `xml:"AutoScalingGroupName"`
	AvailabilityZones                []string         `xml:"AvailabilityZones>member"`
	CreatedTime                      string           `xml:"CreatedTime"`
	DefaultCooldown                  int              `xml:"DefaultCooldown"`
	DesiredCapacity                  int              `xml:"DesiredCapacity"`
	HealthCheckType                  string           `xml:"HealthCheckType"`
	MaxSize                          int              `xml:"MaxSize"`
	MinSize                          int              `xml:"MinSize"`
	NewInstancesProtectedFromScaleIn bool             `xml:"NewInstancesProtectedFromScaleIn"`
	Instances                        []asgInstanceXML `xml:"Instances>member"`
}

type asgInstanceXML struct {
	AvailabilityZone     string `xml:"AvailabilityZone"`
	HealthStatus         string `xml:"HealthStatus"`
	InstanceID           string `xml:"InstanceId"`
	InstanceType         string `xml:"InstanceType,omitempty"`
	LifecycleState       string `xml:"LifecycleState"`
	ProtectedFromScaleIn bool   `xml:"ProtectedFromScaleIn"`
}

// handleDescribeAutoScalingGroups returns every group, or only those named
// by AutoScalingGroupNames.member.N if any are given, in name-sorted order.
func (s *Server) handleDescribeAutoScalingGroups(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var wantNames map[string]bool
	if idx := f.Indices("AutoScalingGroupNames.member"); len(idx) > 0 {
		wantNames = make(map[string]bool, len(idx))
		for _, i := range idx {
			wantNames[f.Get(fmt.Sprintf("AutoScalingGroupNames.member.%d", i))] = true
		}
	}

	names := make([]string, 0, len(s.w.asgs))
	for n := range s.w.asgs {
		if wantNames != nil && !wantNames[n] {
			continue
		}
		names = append(names, n)
	}
	sort.Strings(names)

	groups := make([]asgGroupXML, 0, len(names))
	for _, n := range names {
		groups = append(groups, s.groupToXMLLocked(s.w.asgs[n]))
	}

	return &describeASGResponseXML{
		Xmlns:            asgNamespace,
		Result:           describeASGResultXML{Groups: groups},
		ResponseMetadata: autoScalingResponseMetadataXML{RequestID: requestID},
	}, nil
}

func (s *Server) groupToXMLLocked(g *autoScalingGroup) asgGroupXML {
	live := g.liveInstanceIDs(s.w)
	instances := make([]asgInstanceXML, 0, len(live))
	for _, id := range live {
		inst := s.w.instances[id]
		instances = append(instances, asgInstanceXML{
			AvailabilityZone:     inst.az,
			HealthStatus:         "Healthy",
			InstanceID:           inst.id,
			InstanceType:         inst.instanceType,
			LifecycleState:       "InService",
			ProtectedFromScaleIn: inst.protected,
		})
	}
	return asgGroupXML{
		AutoScalingGroupName:             g.name,
		AvailabilityZones:                append([]string(nil), g.azs...),
		CreatedTime:                      g.createdAt.UTC().Format(timeFormat),
		DefaultCooldown:                  300,
		DesiredCapacity:                  g.desired,
		HealthCheckType:                  "EC2",
		MaxSize:                          g.maxSize,
		MinSize:                          g.minSize,
		NewInstancesProtectedFromScaleIn: g.newInstProtected,
		Instances:                        instances,
	}
}

// --- SetDesiredCapacity ---

type setDesiredCapacityResponseXML struct {
	XMLName          xml.Name                       `xml:"SetDesiredCapacityResponse"`
	Xmlns            string                         `xml:"xmlns,attr"`
	Result           struct{}                       `xml:"SetDesiredCapacityResult"`
	ResponseMetadata autoScalingResponseMetadataXML `xml:"ResponseMetadata"`
}

// handleSetDesiredCapacity grows or shrinks the named group toward
// DesiredCapacity.
//
// Growth launches instances against the group's configured instance type
// (Server.SetGroupInstanceType), round-robining across the group's
// availability zones in AvailabilityZones order; an AZ currently under an
// ICE fault for that instance type simply fails to contribute an instance
// for that slot. Mirroring real Auto Scaling (and the exact windup pattern
// design-doc.md's orderbook package exists to prevent at the Buildflow
// control-plane level): SetDesiredCapacity always succeeds and always
// records the requested capacity as desired, even if fewer instances than
// requested actually launch.
//
// Shrinking terminates only unprotected instances, oldest-member-first.
// Unlike growth, shrink does NOT blindly record the requested capacity: if
// protection leaves the group unable to shed enough instances, desired is
// left at the actual achievable count rather than the lower requested
// value, and the call still succeeds without error.
func (s *Server) handleSetDesiredCapacity(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	name := f.Get("AutoScalingGroupName")
	g, ok := s.w.asgs[name]
	if !ok {
		return nil, newAPIError(http.StatusBadRequest, codeValidationError,
			fmt.Sprintf("AutoScalingGroup name not found - %s", name))
	}
	requested, _ := strconv.Atoi(f.Get("DesiredCapacity"))
	current := len(g.liveInstanceIDs(s.w))

	switch {
	case requested > current:
		s.growGroupLocked(g, requested-current)
		g.desired = requested
	case requested < current:
		s.shrinkGroupLocked(g, current-requested)
		if actual := len(g.liveInstanceIDs(s.w)); actual > requested {
			g.desired = actual
		} else {
			g.desired = requested
		}
	default:
		g.desired = requested
	}

	return &setDesiredCapacityResponseXML{
		Xmlns:            asgNamespace,
		ResponseMetadata: autoScalingResponseMetadataXML{RequestID: requestID},
	}, nil
}

// growGroupLocked launches up to count new instances into g, round-robin
// across g.azs, skipping (without erroring) any AZ currently ICE'd for
// g.instanceType. Caller must hold s.mu.
func (s *Server) growGroupLocked(g *autoScalingGroup, count int) {
	if count <= 0 || len(g.azs) == 0 || g.instanceType == "" {
		return
	}
	launched := 0
	maxAttempts := count * len(g.azs)
	for attempt := 0; launched < count && attempt < maxAttempts; attempt++ {
		az := g.azs[attempt%len(g.azs)]
		if s.w.iceActive(g.instanceType, az) {
			continue
		}
		s.launchInstanceLocked(g.instanceType, az, false, nil, g.name)
		launched++
	}
}

// shrinkGroupLocked terminates up to count unprotected member instances of
// g, in membership order, never touching a ProtectedFromScaleIn instance.
// It also drops any already-gone member IDs from g.instances. Caller must
// hold s.mu.
func (s *Server) shrinkGroupLocked(g *autoScalingGroup, count int) {
	terminated := 0
	kept := make([]string, 0, len(g.instances))
	for _, id := range g.instances {
		inst, ok := s.w.instances[id]
		if !ok || inst.state == StateTerminated {
			continue
		}
		if terminated < count && !inst.protected {
			s.markTerminatedLocked(inst)
			terminated++
			continue
		}
		kept = append(kept, id)
	}
	g.instances = kept
}

// --- SetInstanceProtection ---

type setInstanceProtectionResponseXML struct {
	XMLName          xml.Name                       `xml:"SetInstanceProtectionResponse"`
	Xmlns            string                         `xml:"xmlns,attr"`
	Result           struct{}                       `xml:"SetInstanceProtectionResult"`
	ResponseMetadata autoScalingResponseMetadataXML `xml:"ResponseMetadata"`
}

// handleSetInstanceProtection sets ProtectedFromScaleIn on every named
// member of the group; instance IDs that are not current members of the
// named group are silently ignored, matching this fake's minimal scope.
func (s *Server) handleSetInstanceProtection(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	name := f.Get("AutoScalingGroupName")
	g, ok := s.w.asgs[name]
	if !ok {
		return nil, newAPIError(http.StatusBadRequest, codeValidationError,
			fmt.Sprintf("AutoScalingGroup name not found - %s", name))
	}
	protected, _ := strconv.ParseBool(f.Get("ProtectedFromScaleIn"))
	for _, i := range f.Indices("InstanceIds.member") {
		id := f.Get(fmt.Sprintf("InstanceIds.member.%d", i))
		if inst, ok := s.w.instances[id]; ok && inst.asgName == g.name {
			inst.protected = protected
		}
	}

	return &setInstanceProtectionResponseXML{
		Xmlns:            asgNamespace,
		ResponseMetadata: autoScalingResponseMetadataXML{RequestID: requestID},
	}, nil
}

// --- TerminateInstanceInAutoScalingGroup ---

type terminateInASGResponseXML struct {
	XMLName          xml.Name                       `xml:"TerminateInstanceInAutoScalingGroupResponse"`
	Xmlns            string                         `xml:"xmlns,attr"`
	Result           terminateInASGResultXML        `xml:"TerminateInstanceInAutoScalingGroupResult"`
	ResponseMetadata autoScalingResponseMetadataXML `xml:"ResponseMetadata"`
}

type terminateInASGResultXML struct {
	Activity activityXML `xml:"Activity"`
}

type activityXML struct {
	ActivityID           string `xml:"ActivityId"`
	AutoScalingGroupName string `xml:"AutoScalingGroupName"`
	Cause                string `xml:"Cause"`
	StartTime            string `xml:"StartTime"`
	StatusCode           string `xml:"StatusCode"`
}

// handleTerminateInstanceInAutoScalingGroup terminates a single group
// member, refusing with ValidationError if the instance is protected from
// scale-in or is not a member of any group. On success it removes the
// instance from its group and, if ShouldDecrementDesiredCapacity is set,
// decrements the group's desired capacity (never below zero).
func (s *Server) handleTerminateInstanceInAutoScalingGroup(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	id := f.Get("InstanceId")
	decrement, _ := strconv.ParseBool(f.Get("ShouldDecrementDesiredCapacity"))

	inst, ok := s.w.instances[id]
	if !ok || inst.asgName == "" {
		return nil, newAPIError(http.StatusBadRequest, codeValidationError,
			fmt.Sprintf("Instance Id not found - %s", id))
	}
	if inst.protected {
		return nil, newAPIError(http.StatusBadRequest, codeValidationError,
			fmt.Sprintf("Instance %s is protected from scale in and cannot be terminated", id))
	}

	groupName := inst.asgName
	s.markTerminatedLocked(inst)
	if g, ok := s.w.asgs[groupName]; ok {
		kept := make([]string, 0, len(g.instances))
		for _, gid := range g.instances {
			if gid != id {
				kept = append(kept, gid)
			}
		}
		g.instances = kept
		if decrement && g.desired > 0 {
			g.desired--
		}
	}

	now := s.now().UTC()
	return &terminateInASGResponseXML{
		Xmlns: asgNamespace,
		Result: terminateInASGResultXML{Activity: activityXML{
			ActivityID:           s.nextActivityID(),
			AutoScalingGroupName: groupName,
			Cause:                fmt.Sprintf("At %s instance %s was taken out of service in response to a user request", now.Format(time.RFC3339), id),
			StartTime:            now.Format(timeFormat),
			StatusCode:           "Successful",
		}},
		ResponseMetadata: autoScalingResponseMetadataXML{RequestID: requestID},
	}, nil
}
