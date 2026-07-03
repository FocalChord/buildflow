package fakeaws

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"strconv"
)

// The wire-format details in this file (field names, list-wrapper style,
// which responses the SDK actually inspects) were verified against the
// generated aws-sdk-go-v2 EC2 client source
// (service/ec2@v1.311.0/{serializers,deserializers}.go), not guessed. Two
// notable, non-obvious findings baked in here:
//
//   - The SDK's EC2 list *request* fields are singular and unwrapped
//     despite the plural Go field names: instance ID lists serialize as
//     "InstanceId.1", "InstanceId.2" (not "InstanceIds.N"), and
//     CreateFleet's tag specifications serialize under "TagSpecification.N"
//     (not "TagSpecifications.N").
//   - CreateFleet's success response fields are "fleetInstanceSet" and
//     "errorSet", not "Instances"/"Errors".
//   - For ModifyInstanceAttribute and CreateTags, the SDK discards the
//     response body entirely (io.Copy to io.Discard) and only inspects the
//     HTTP status code, so their response bodies below are cosmetic
//     (matching real AWS shapes for realism, not because the client needs
//     them).
//   - On success, the SDK reads the request ID from the X-Amzn-Requestid
//     HTTP header, not from a body element; this server sets that header
//     on every response for realism and so RequestID-based assertions in
//     tests can use it.

// lifecycleName returns the EC2 "lifecycle" string for a launched instance.
func lifecycleName(spot bool) string {
	if spot {
		return "spot"
	}
	return "on-demand"
}

// --- CreateFleet ---

type createFleetResponseXML struct {
	XMLName   xml.Name           `xml:"CreateFleetResponse"`
	Xmlns     string             `xml:"xmlns,attr"`
	RequestID string             `xml:"requestId"`
	FleetID   string             `xml:"fleetId"`
	Instances []fleetInstanceXML `xml:"fleetInstanceSet>item"`
	Errors    []fleetErrorXML    `xml:"errorSet>item"`
}

type fleetInstanceXML struct {
	Lifecycle    string   `xml:"lifecycle"`
	InstanceType string   `xml:"instanceType"`
	InstanceIDs  []string `xml:"instanceIds>item"`
}

type fleetErrorXML struct {
	ErrorCode    string `xml:"errorCode"`
	ErrorMessage string `xml:"errorMessage"`
	Lifecycle    string `xml:"lifecycle"`
}

// fleetOverride is one parsed LaunchTemplateConfigs[].Overrides[] entry.
type fleetOverride struct {
	instanceType string
	az           string
}

// parseFleetOverrides walks every LaunchTemplateConfigs[].Overrides[] entry
// in the order the SDK enumerates LaunchTemplateConfigs (outer, ascending
// index) then Overrides within each config (inner, ascending index). That
// order is this fake's documented, deterministic fill order for CreateFleet.
func parseFleetOverrides(f *form) []fleetOverride {
	var overrides []fleetOverride
	for _, ci := range f.Indices("LaunchTemplateConfigs") {
		ovPrefix := fmt.Sprintf("LaunchTemplateConfigs.%d.Overrides", ci)
		for _, oi := range f.Indices(ovPrefix) {
			overrides = append(overrides, fleetOverride{
				instanceType: f.Get(fmt.Sprintf("%s.%d.InstanceType", ovPrefix, oi)),
				az:           f.Get(fmt.Sprintf("%s.%d.AvailabilityZone", ovPrefix, oi)),
			})
		}
	}
	return overrides
}

// parseFleetTags walks CreateFleet's TagSpecification.N.Tag.M.{Key,Value}
// entries and merges every tag across every specification into one map
// (this server only ever launches "instance" resources, so ResourceType is
// not distinguished).
func parseFleetTags(f *form) map[string]string {
	tags := make(map[string]string)
	for _, ti := range f.Indices("TagSpecification") {
		tagPrefix := fmt.Sprintf("TagSpecification.%d.Tag", ti)
		for _, tj := range f.Indices(tagPrefix) {
			k := f.Get(fmt.Sprintf("%s.%d.Key", tagPrefix, tj))
			v := f.Get(fmt.Sprintf("%s.%d.Value", tagPrefix, tj))
			tags[k] = v
		}
	}
	return tags
}

// handleCreateFleet implements CreateFleet for Type=instant. It fills
// TargetCapacitySpecification.TotalTargetCapacity units of capacity from
// the overrides in parseFleetOverrides order, one override at a time: a
// working (non-ICE'd) override supplies as many units as still needed (a
// single override is not a one-shot "slot" — it can launch every remaining
// instance by itself, matching real CreateFleet's pooled fill behavior),
// while an override under an active ICE fault contributes exactly one
// errorSet entry and is skipped entirely, falling through to the next
// override in the list. If the server-wide partial-fill limit is reached
// partway through, filling stops and every still-unfulfilled capacity unit
// gets its own errorSet entry too (round-robin-attributed across the
// overrides list, purely for a realistic instanceType/az on the error), so
// Instances and Errors always account for the full requested capacity.
func (s *Server) handleCreateFleet(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	totalTarget, _ := strconv.Atoi(f.Get("TargetCapacitySpecification.TotalTargetCapacity"))
	defaultType := f.Get("TargetCapacitySpecification.DefaultTargetCapacityType")
	spot := defaultType == "spot"
	tags := parseFleetTags(f)
	overrides := parseFleetOverrides(f)

	fleetID := s.nextFleetID()
	limit := s.partialFillLimit
	launchedThisCall := 0

	type group struct {
		xml fleetInstanceXML
	}
	byType := make(map[string]*group)
	var order []string
	var errs []fleetErrorXML

	addError := func(ov fleetOverride) {
		errs = append(errs, fleetErrorXML{
			ErrorCode:    codeInsufficientInstanceCapacity,
			ErrorMessage: fmt.Sprintf("Insufficient capacity for %s in %s", ov.instanceType, ov.az),
			Lifecycle:    lifecycleName(spot),
		})
	}
	launchFrom := func(ov fleetOverride, n int) {
		g, ok := byType[ov.instanceType]
		if !ok {
			g = &group{xml: fleetInstanceXML{Lifecycle: lifecycleName(spot), InstanceType: ov.instanceType}}
			byType[ov.instanceType] = g
			order = append(order, ov.instanceType)
		}
		for i := 0; i < n; i++ {
			inst := s.launchInstanceLocked(ov.instanceType, ov.az, spot, tags, "")
			g.xml.InstanceIDs = append(g.xml.InstanceIDs, inst.id)
		}
		launchedThisCall += n
	}

	remaining := totalTarget
	i := 0
	for remaining > 0 && i < len(overrides) {
		ov := overrides[i]
		if s.w.iceActive(ov.instanceType, ov.az) {
			addError(ov)
			i++
			continue
		}
		n := remaining
		if limit > 0 {
			if budget := limit - launchedThisCall; n > budget {
				n = budget
			}
		}
		if n <= 0 {
			break // partial-fill limit fully consumed; nothing more can launch
		}
		launchFrom(ov, n)
		remaining -= n
		i++
	}
	// Whatever capacity is still unfulfilled (partial-fill limit reached, or
	// every remaining override was ICE'd) gets one error entry per unit.
	if remaining > 0 && len(overrides) > 0 {
		for u := 0; u < remaining; u++ {
			addError(overrides[(i+u)%len(overrides)])
		}
	}

	instancesXML := make([]fleetInstanceXML, 0, len(order))
	for _, k := range order {
		instancesXML = append(instancesXML, byType[k].xml)
	}

	return &createFleetResponseXML{
		Xmlns:     ec2Namespace,
		RequestID: requestID,
		FleetID:   fleetID,
		Instances: instancesXML,
		Errors:    errs,
	}, nil
}

// --- DescribeInstances ---

type describeInstancesResponseXML struct {
	XMLName      xml.Name         `xml:"DescribeInstancesResponse"`
	Xmlns        string           `xml:"xmlns,attr"`
	RequestID    string           `xml:"requestId"`
	Reservations []reservationXML `xml:"reservationSet>item"`
}

type reservationXML struct {
	ReservationID string        `xml:"reservationId"`
	OwnerID       string        `xml:"ownerId"`
	Instances     []instanceXML `xml:"instancesSet>item"`
}

type instanceXML struct {
	InstanceID        string           `xml:"instanceId"`
	InstanceType      string           `xml:"instanceType"`
	InstanceLifecycle string           `xml:"instanceLifecycle,omitempty"`
	Placement         placementXML     `xml:"placement"`
	State             instanceStateXML `xml:"instanceState"`
	Tags              []tagXML         `xml:"tagSet>item"`
	LaunchTime        string           `xml:"launchTime"`
	StateReason       *stateReasonXML  `xml:"stateReason,omitempty"`
}

type placementXML struct {
	AvailabilityZone string `xml:"availabilityZone"`
}

type instanceStateXML struct {
	Code int    `xml:"code"`
	Name string `xml:"name"`
}

type tagXML struct {
	Key   string `xml:"key"`
	Value string `xml:"value"`
}

type stateReasonXML struct {
	Code    string `xml:"code"`
	Message string `xml:"message"`
}

// instanceMatchesFilters reports whether inst satisfies every Filter.N
// entry in f (instance-state-name and tag:KEY are the only filter names
// this server understands; unknown filter names are ignored rather than
// rejected, matching this fake's minimal scope).
func instanceMatchesFilters(inst *instance, f *form) bool {
	for _, fi := range f.Indices("Filter") {
		name := f.Get(fmt.Sprintf("Filter.%d.Name", fi))
		valuePrefix := fmt.Sprintf("Filter.%d.Value", fi)
		valueIndices := f.Indices(valuePrefix)
		values := make([]string, 0, len(valueIndices))
		for _, vi := range valueIndices {
			values = append(values, f.Get(fmt.Sprintf("%s.%d", valuePrefix, vi)))
		}
		if !filterMatches(inst, name, values) {
			return false
		}
	}
	return true
}

func filterMatches(inst *instance, name string, values []string) bool {
	switch {
	case name == "instance-state-name":
		return containsString(values, string(inst.state))
	case len(name) > 4 && name[:4] == "tag:":
		key := name[4:]
		v, ok := inst.tags[key]
		return ok && containsString(values, v)
	default:
		return true
	}
}

func containsString(haystack []string, needle string) bool {
	for _, v := range haystack {
		if v == needle {
			return true
		}
	}
	return false
}

// handleDescribeInstances implements DescribeInstances with
// instance-state-name and tag:KEY filters, plus explicit InstanceId
// selection. Every matched instance is reported as its own single-instance
// reservation; the SDK only walks reservationSet>item>instancesSet>item
// regardless of grouping, so this is a faithful simplification.
func (s *Server) handleDescribeInstances(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var wantIDs map[string]bool
	if idx := f.Indices("InstanceId"); len(idx) > 0 {
		wantIDs = make(map[string]bool, len(idx))
		for _, i := range idx {
			wantIDs[f.Get(fmt.Sprintf("InstanceId.%d", i))] = true
		}
	}

	var reservations []reservationXML
	for _, id := range s.w.sortedInstanceIDs() {
		inst := s.w.instances[id]
		if wantIDs != nil && !wantIDs[id] {
			continue
		}
		if !instanceMatchesFilters(inst, f) {
			continue
		}
		reservations = append(reservations, reservationXML{
			ReservationID: "r-" + id[len("i-"):],
			OwnerID:       "000000000000",
			Instances:     []instanceXML{instanceToXML(inst)},
		})
	}

	return &describeInstancesResponseXML{
		Xmlns:        ec2Namespace,
		RequestID:    requestID,
		Reservations: reservations,
	}, nil
}

func instanceToXML(inst *instance) instanceXML {
	tags := make([]tagXML, 0, len(inst.tags))
	for k, v := range inst.tags {
		tags = append(tags, tagXML{Key: k, Value: v})
	}
	var lifecycle string
	if inst.spot {
		lifecycle = "spot"
	}
	var reason *stateReasonXML
	if inst.stateReasonCode != "" {
		reason = &stateReasonXML{Code: inst.stateReasonCode, Message: inst.stateReasonMsg}
	}
	return instanceXML{
		InstanceID:        inst.id,
		InstanceType:      inst.instanceType,
		InstanceLifecycle: lifecycle,
		Placement:         placementXML{AvailabilityZone: inst.az},
		State:             instanceStateXML{Code: stateCode(inst.state), Name: string(inst.state)},
		Tags:              tags,
		LaunchTime:        inst.launchTime.UTC().Format("2006-01-02T15:04:05.000Z"),
		StateReason:       reason,
	}
}

// --- TerminateInstances / StopInstances / StartInstances ---

// instanceStateChangeResponseXML deliberately leaves XMLName untagged: its
// root element name varies per action (TerminateInstancesResponse,
// StopInstancesResponse, StartInstancesResponse), and encoding/xml only
// honors a runtime-set XMLName.Local when the field carries no xml tag of
// its own.
type instanceStateChangeResponseXML struct {
	XMLName   xml.Name
	Xmlns     string                   `xml:"xmlns,attr"`
	RequestID string                   `xml:"requestId"`
	Instances []instanceStateChangeXML `xml:"instancesSet>item"`
}

type instanceStateChangeXML struct {
	InstanceID    string           `xml:"instanceId"`
	CurrentState  instanceStateXML `xml:"currentState"`
	PreviousState instanceStateXML `xml:"previousState"`
}

// requireInstances resolves every InstanceId.N in f, failing the whole call
// with InvalidInstanceID.NotFound (matching real AWS's up-front validation)
// if any named instance is unknown. Caller must hold s.mu.
func (s *Server) requireInstancesLocked(f *form) ([]*instance, *apiError) {
	idx := f.Indices("InstanceId")
	out := make([]*instance, 0, len(idx))
	for _, i := range idx {
		id := f.Get(fmt.Sprintf("InstanceId.%d", i))
		inst, ok := s.w.instances[id]
		if !ok {
			return nil, newAPIError(http.StatusBadRequest, codeInvalidInstanceIDNotFound,
				fmt.Sprintf("The instance ID '%s' does not exist", id))
		}
		out = append(out, inst)
	}
	return out, nil
}

// handleTerminateInstances drives running/pending/stopping/stopped
// instances to "terminated". Terminate/stop/start transitions are modeled
// synchronously in this fake (see package doc comment); only the
// pending-to-running boot hold is asynchronous, so the response's
// CurrentState always reflects the real API's immediate "shutting-down"
// answer even though this server's internal state has already settled to
// "terminated" by the time the response is written.
func (s *Server) handleTerminateInstances(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	insts, apiErr := s.requireInstancesLocked(f)
	if apiErr != nil {
		return nil, apiErr
	}
	changes := make([]instanceStateChangeXML, 0, len(insts))
	for _, inst := range insts {
		previous := inst.state
		current := StateShuttingDown
		if previous == StateTerminated {
			current = StateTerminated
		} else {
			s.markTerminatedLocked(inst)
		}
		changes = append(changes, instanceStateChangeXML{
			InstanceID:    inst.id,
			CurrentState:  instanceStateXML{Code: stateCode(current), Name: string(current)},
			PreviousState: instanceStateXML{Code: stateCode(previous), Name: string(previous)},
		})
	}
	return namedStateChangeResponse("TerminateInstancesResponse", requestID, changes), nil
}

// handleStopInstances drives running/pending instances to "stopped".
// Instances already stopped are a no-op success (current==previous==
// stopped, matching real AWS); any other state is IncorrectInstanceState.
func (s *Server) handleStopInstances(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	insts, apiErr := s.requireInstancesLocked(f)
	if apiErr != nil {
		return nil, apiErr
	}
	changes := make([]instanceStateChangeXML, 0, len(insts))
	for _, inst := range insts {
		previous := inst.state
		var current InstanceState
		switch previous {
		case StateStopped:
			current = StateStopped
		case StateRunning, StatePending:
			current = StateStopping
			inst.state = StateStopped
		default:
			return nil, newAPIError(http.StatusBadRequest, codeIncorrectInstanceState,
				fmt.Sprintf("instance %s is in state %s", inst.id, previous))
		}
		changes = append(changes, instanceStateChangeXML{
			InstanceID:    inst.id,
			CurrentState:  instanceStateXML{Code: stateCode(current), Name: string(current)},
			PreviousState: instanceStateXML{Code: stateCode(previous), Name: string(previous)},
		})
	}
	return namedStateChangeResponse("StopInstancesResponse", requestID, changes), nil
}

// handleStartInstances drives stopped instances to "running", by way of
// "pending" and this server's normal boot-latency mechanism. Instances
// already running are a no-op success; any other state is
// IncorrectInstanceState.
func (s *Server) handleStartInstances(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	insts, apiErr := s.requireInstancesLocked(f)
	if apiErr != nil {
		return nil, apiErr
	}
	changes := make([]instanceStateChangeXML, 0, len(insts))
	for _, inst := range insts {
		previous := inst.state
		var current InstanceState
		switch previous {
		case StateRunning:
			current = StateRunning
		case StateStopped:
			current = StatePending
			inst.state = StatePending
			s.scheduleBootLocked(inst)
		default:
			return nil, newAPIError(http.StatusBadRequest, codeIncorrectInstanceState,
				fmt.Sprintf("instance %s is in state %s", inst.id, previous))
		}
		changes = append(changes, instanceStateChangeXML{
			InstanceID:    inst.id,
			CurrentState:  instanceStateXML{Code: stateCode(current), Name: string(current)},
			PreviousState: instanceStateXML{Code: stateCode(previous), Name: string(previous)},
		})
	}
	return namedStateChangeResponse("StartInstancesResponse", requestID, changes), nil
}

// namedStateChangeResponse builds an instanceStateChangeResponseXML with
// the given root element name, since Terminate/Stop/StartInstances share an
// identical payload shape but a different action-named root element.
func namedStateChangeResponse(rootName, requestID string, changes []instanceStateChangeXML) *instanceStateChangeResponseXML {
	return &instanceStateChangeResponseXML{
		XMLName:   xml.Name{Local: rootName},
		Xmlns:     ec2Namespace,
		RequestID: requestID,
		Instances: changes,
	}
}

// --- ModifyInstanceAttribute ---

type modifyInstanceAttributeResponseXML struct {
	XMLName   xml.Name `xml:"ModifyInstanceAttributeResponse"`
	Xmlns     string   `xml:"xmlns,attr"`
	RequestID string   `xml:"requestId"`
	Return    bool     `xml:"return"`
}

// handleModifyInstanceAttribute implements the InstanceType.Value mutation
// only, the one attribute this fake's contract tests need. It is only
// permitted while the instance is stopped, matching real AWS.
func (s *Server) handleModifyInstanceAttribute(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	id := f.Get("InstanceId")
	inst, ok := s.w.instances[id]
	if !ok {
		return nil, newAPIError(http.StatusBadRequest, codeInvalidInstanceIDNotFound,
			fmt.Sprintf("The instance ID '%s' does not exist", id))
	}
	newType := f.Get("InstanceType.Value")
	if newType != "" {
		if inst.state != StateStopped {
			return nil, newAPIError(http.StatusBadRequest, codeIncorrectInstanceState,
				fmt.Sprintf("instance %s is in state %s; must be stopped to modify instanceType", inst.id, inst.state))
		}
		inst.instanceType = newType
	}
	return &modifyInstanceAttributeResponseXML{Xmlns: ec2Namespace, RequestID: requestID, Return: true}, nil
}

// --- CreateTags ---

type createTagsResponseXML struct {
	XMLName   xml.Name `xml:"CreateTagsResponse"`
	Xmlns     string   `xml:"xmlns,attr"`
	RequestID string   `xml:"requestId"`
	Return    bool     `xml:"return"`
}

// handleCreateTags attaches Tag.N.{Key,Value} pairs to every named
// ResourceId.N (this fake only supports instance resources).
func (s *Server) handleCreateTags(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var targets []*instance
	for _, i := range f.Indices("ResourceId") {
		id := f.Get(fmt.Sprintf("ResourceId.%d", i))
		inst, ok := s.w.instances[id]
		if !ok {
			return nil, newAPIError(http.StatusBadRequest, codeInvalidInstanceIDNotFound,
				fmt.Sprintf("The instance ID '%s' does not exist", id))
		}
		targets = append(targets, inst)
	}

	tags := make(map[string]string)
	for _, i := range f.Indices("Tag") {
		k := f.Get(fmt.Sprintf("Tag.%d.Key", i))
		v := f.Get(fmt.Sprintf("Tag.%d.Value", i))
		tags[k] = v
	}

	for _, inst := range targets {
		for k, v := range tags {
			inst.tags[k] = v
		}
	}
	return &createTagsResponseXML{Xmlns: ec2Namespace, RequestID: requestID, Return: true}, nil
}

// --- DescribeInstanceStatus ---

type describeInstanceStatusResponseXML struct {
	XMLName   xml.Name            `xml:"DescribeInstanceStatusResponse"`
	Xmlns     string              `xml:"xmlns,attr"`
	RequestID string              `xml:"requestId"`
	Statuses  []instanceStatusXML `xml:"instanceStatusSet>item"`
}

type instanceStatusXML struct {
	InstanceID       string                `xml:"instanceId"`
	AvailabilityZone string                `xml:"availabilityZone"`
	InstanceState    instanceStateXML      `xml:"instanceState"`
	InstanceStatus   instanceStatusSummary `xml:"instanceStatus"`
	SystemStatus     instanceStatusSummary `xml:"systemStatus"`
}

type instanceStatusSummary struct {
	Status string `xml:"status"`
}

// handleDescribeInstanceStatus reports "ok" status for running instances
// only, unless IncludeAllInstances=true is set, matching real AWS's default
// scope. The events set is always empty: this fake models no scheduled
// maintenance events.
func (s *Server) handleDescribeInstanceStatus(f *form, requestID string) (any, *apiError) {
	s.mu.Lock()
	defer s.mu.Unlock()

	includeAll, _ := strconv.ParseBool(f.Get("IncludeAllInstances"))

	var wantIDs map[string]bool
	if idx := f.Indices("InstanceId"); len(idx) > 0 {
		wantIDs = make(map[string]bool, len(idx))
		for _, i := range idx {
			wantIDs[f.Get(fmt.Sprintf("InstanceId.%d", i))] = true
		}
	}

	var statuses []instanceStatusXML
	for _, id := range s.w.sortedInstanceIDs() {
		inst := s.w.instances[id]
		if wantIDs != nil && !wantIDs[id] {
			continue
		}
		if inst.state != StateRunning && !includeAll {
			continue
		}
		var summary instanceStatusSummary
		if inst.state == StateRunning {
			summary = instanceStatusSummary{Status: "ok"}
		}
		statuses = append(statuses, instanceStatusXML{
			InstanceID:       inst.id,
			AvailabilityZone: inst.az,
			InstanceState:    instanceStateXML{Code: stateCode(inst.state), Name: string(inst.state)},
			InstanceStatus:   summary,
			SystemStatus:     summary,
		})
	}

	return &describeInstanceStatusResponseXML{Xmlns: ec2Namespace, RequestID: requestID, Statuses: statuses}, nil
}
