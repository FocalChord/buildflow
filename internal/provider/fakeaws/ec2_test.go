package fakeaws

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
)

// pollUntil polls cond every 5ms until it returns true or ctx is done, in
// which case the test fails. This is the bounded-poll pattern the task
// requires in place of any sleep long enough to mask a real race.
func pollUntil(ctx context.Context, t *testing.T, cond func() bool) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if cond() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("condition not met before deadline: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func basicFleetInput(instanceType, az string) *ec2.CreateFleetInput {
	return &ec2.CreateFleetInput{
		Type: ec2types.FleetTypeInstant,
		TargetCapacitySpecification: &ec2types.TargetCapacitySpecificationRequest{
			TotalTargetCapacity:       aws.Int32(1),
			DefaultTargetCapacityType: ec2types.DefaultTargetCapacityTypeOnDemand,
		},
		LaunchTemplateConfigs: []ec2types.FleetLaunchTemplateConfigRequest{
			{
				Overrides: []ec2types.FleetLaunchTemplateOverridesRequest{
					{InstanceType: ec2types.InstanceType(instanceType), AvailabilityZone: aws.String(az)},
				},
			},
		},
	}
}

func describeStates(ctx context.Context, t *testing.T, client *ec2.Client, ids []string) map[string]string {
	t.Helper()
	out, err := client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: ids})
	if err != nil {
		t.Fatalf("DescribeInstances: %v", err)
	}
	states := make(map[string]string)
	for _, r := range out.Reservations {
		for _, i := range r.Instances {
			states[aws.ToString(i.InstanceId)] = string(i.State.Name)
		}
	}
	return states
}

func TestCreateFleet_HappyPath_TagsAndBootTransition(t *testing.T) {
	s := New(WithBootLatency(20 * time.Millisecond))
	s.Start()
	t.Cleanup(s.Close)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	req := basicFleetInput("m7g.xlarge", "us-test-1a")
	req.TargetCapacitySpecification.TotalTargetCapacity = aws.Int32(2)
	req.TagSpecifications = []ec2types.TagSpecification{
		{
			ResourceType: ec2types.ResourceTypeInstance,
			Tags:         []ec2types.Tag{{Key: aws.String("Name"), Value: aws.String("demo")}},
		},
	}

	out, err := client.CreateFleet(ctx, req)
	if err != nil {
		t.Fatalf("CreateFleet: %v", err)
	}
	if aws.ToString(out.FleetId) == "" {
		t.Fatalf("expected a fleetId, got %#v", out)
	}
	if len(out.Errors) != 0 {
		t.Fatalf("expected no errors, got %#v", out.Errors)
	}
	var ids []string
	for _, fi := range out.Instances {
		ids = append(ids, fi.InstanceIds...)
	}
	if len(ids) != 2 {
		t.Fatalf("expected 2 launched instances, got %d: %v", len(ids), ids)
	}

	// Instances start pending.
	for id, state := range describeStates(ctx, t, client, ids) {
		if state != "pending" {
			t.Fatalf("instance %s: expected pending immediately after launch, got %s", id, state)
		}
	}
	if got := s.Launched(); got != 2 {
		t.Fatalf("Launched() = %d, want 2", got)
	}

	// Boot latency elapses; they transition to running.
	pollUntil(ctx, t, func() bool {
		states := describeStates(ctx, t, client, ids)
		for _, state := range states {
			if state != "running" {
				return false
			}
		}
		return true
	})

	// Tags round-tripped correctly.
	descOut, err := client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: ids})
	if err != nil {
		t.Fatalf("DescribeInstances: %v", err)
	}
	for _, r := range descOut.Reservations {
		for _, i := range r.Instances {
			found := false
			for _, tag := range i.Tags {
				if aws.ToString(tag.Key) == "Name" && aws.ToString(tag.Value) == "demo" {
					found = true
				}
			}
			if !found {
				t.Fatalf("instance %s missing expected tag Name=demo: %#v", aws.ToString(i.InstanceId), i.Tags)
			}
			if string(i.InstanceType) != "m7g.xlarge" {
				t.Fatalf("unexpected instance type %q", i.InstanceType)
			}
			if i.Placement == nil || aws.ToString(i.Placement.AvailabilityZone) != "us-test-1a" {
				t.Fatalf("unexpected placement: %#v", i.Placement)
			}
		}
	}
}

func TestCreateFleet_ICE_FallsThroughToSecondOverride(t *testing.T) {
	s := newTestServer(t)
	s.SetICE("m7g.xlarge", "us-test-1a", true)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	req := &ec2.CreateFleetInput{
		Type: ec2types.FleetTypeInstant,
		TargetCapacitySpecification: &ec2types.TargetCapacitySpecificationRequest{
			TotalTargetCapacity:       aws.Int32(1),
			DefaultTargetCapacityType: ec2types.DefaultTargetCapacityTypeOnDemand,
		},
		LaunchTemplateConfigs: []ec2types.FleetLaunchTemplateConfigRequest{
			{
				Overrides: []ec2types.FleetLaunchTemplateOverridesRequest{
					{InstanceType: "m7g.xlarge", AvailabilityZone: aws.String("us-test-1a")},
					{InstanceType: "m7g.xlarge", AvailabilityZone: aws.String("us-test-1b")},
				},
			},
		},
	}

	out, err := client.CreateFleet(ctx, req)
	if err != nil {
		t.Fatalf("CreateFleet: %v", err)
	}
	if len(out.Errors) != 1 {
		t.Fatalf("expected exactly 1 ICE error entry, got %d: %#v", len(out.Errors), out.Errors)
	}
	if got := aws.ToString(out.Errors[0].ErrorCode); got != codeInsufficientInstanceCapacity {
		t.Fatalf("errorCode = %q, want %q", got, codeInsufficientInstanceCapacity)
	}
	var ids []string
	for _, fi := range out.Instances {
		ids = append(ids, fi.InstanceIds...)
	}
	if len(ids) != 1 {
		t.Fatalf("expected exactly 1 launched instance (from the second override), got %d", len(ids))
	}
	states := describeStates(ctx, t, client, ids)
	for id, state := range states {
		if state != "running" && state != "pending" {
			t.Fatalf("instance %s: unexpected state %s", id, state)
		}
	}

	// Confirm it actually landed in the non-ICE'd AZ.
	descOut, err := client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: ids})
	if err != nil {
		t.Fatalf("DescribeInstances: %v", err)
	}
	az := aws.ToString(descOut.Reservations[0].Instances[0].Placement.AvailabilityZone)
	if az != "us-test-1b" {
		t.Fatalf("launched instance in AZ %q, want us-test-1b (the un-ICE'd override)", az)
	}
}

func TestCreateFleet_PartialFill(t *testing.T) {
	s := newTestServer(t)
	s.SetPartialFillLimit(2)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	req := &ec2.CreateFleetInput{
		Type: ec2types.FleetTypeInstant,
		TargetCapacitySpecification: &ec2types.TargetCapacitySpecificationRequest{
			TotalTargetCapacity:       aws.Int32(4),
			DefaultTargetCapacityType: ec2types.DefaultTargetCapacityTypeOnDemand,
		},
		LaunchTemplateConfigs: []ec2types.FleetLaunchTemplateConfigRequest{
			{
				Overrides: []ec2types.FleetLaunchTemplateOverridesRequest{
					{InstanceType: "c7g.large", AvailabilityZone: aws.String("us-test-1a")},
					{InstanceType: "c7g.large", AvailabilityZone: aws.String("us-test-1a")},
					{InstanceType: "c7g.large", AvailabilityZone: aws.String("us-test-1a")},
					{InstanceType: "c7g.large", AvailabilityZone: aws.String("us-test-1a")},
				},
			},
		},
	}

	out, err := client.CreateFleet(ctx, req)
	if err != nil {
		t.Fatalf("CreateFleet: %v", err)
	}
	var ids []string
	for _, fi := range out.Instances {
		ids = append(ids, fi.InstanceIds...)
	}
	if len(ids) != 2 {
		t.Fatalf("expected exactly 2 launched instances (partial fill limit), got %d", len(ids))
	}
	if len(out.Errors) != 2 {
		t.Fatalf("expected exactly 2 Errors entries for the unfulfilled overrides, got %d: %#v", len(out.Errors), out.Errors)
	}
	for _, e := range out.Errors {
		if aws.ToString(e.ErrorCode) != codeInsufficientInstanceCapacity {
			t.Fatalf("unexpected error code %q", aws.ToString(e.ErrorCode))
		}
	}
	if got := s.Launched(); got != 2 {
		t.Fatalf("Launched() = %d, want 2", got)
	}
}

func TestThrottle_ThenSuccess_SDKRetriesAbsorbIt(t *testing.T) {
	s := newTestServer(t)
	s.ThrottleNext("DescribeInstances", 2)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	_, err := client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{})
	if err != nil {
		t.Fatalf("DescribeInstances should have succeeded after SDK retries absorbed 2 throttles, got: %v", err)
	}
	// 2 throttled + 1 success = 3 calls seen server-side.
	if got := s.CallCount("DescribeInstances"); got != 3 {
		t.Fatalf("CallCount(DescribeInstances) = %d, want 3 (2 throttled + 1 success)", got)
	}
}

func TestStopModifyStart_Flow(t *testing.T) {
	s := newTestServer(t)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	out, err := client.CreateFleet(ctx, basicFleetInput("t3.micro", "us-test-1a"))
	if err != nil {
		t.Fatalf("CreateFleet: %v", err)
	}
	id := out.Instances[0].InstanceIds[0]

	if _, err := client.StopInstances(ctx, &ec2.StopInstancesInput{InstanceIds: []string{id}}); err != nil {
		t.Fatalf("StopInstances: %v", err)
	}
	if states := describeStates(ctx, t, client, []string{id}); states[id] != "stopped" {
		t.Fatalf("after StopInstances, state = %s, want stopped", states[id])
	}

	if _, err := client.ModifyInstanceAttribute(ctx, &ec2.ModifyInstanceAttributeInput{
		InstanceId:   aws.String(id),
		InstanceType: &ec2types.AttributeValue{Value: aws.String("m7g.2xlarge")},
	}); err != nil {
		t.Fatalf("ModifyInstanceAttribute while stopped: %v", err)
	}

	if _, err := client.StartInstances(ctx, &ec2.StartInstancesInput{InstanceIds: []string{id}}); err != nil {
		t.Fatalf("StartInstances: %v", err)
	}
	pollUntil(ctx, t, func() bool {
		return describeStates(ctx, t, client, []string{id})[id] == "running"
	})

	descOut, err := client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: []string{id}})
	if err != nil {
		t.Fatalf("DescribeInstances: %v", err)
	}
	gotType := string(descOut.Reservations[0].Instances[0].InstanceType)
	if gotType != "m7g.2xlarge" {
		t.Fatalf("instance type after ModifyInstanceAttribute+restart = %q, want m7g.2xlarge", gotType)
	}
}

func TestModifyInstanceAttribute_WhileRunning_IncorrectInstanceState(t *testing.T) {
	s := newTestServer(t)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	out, err := client.CreateFleet(ctx, basicFleetInput("t3.micro", "us-test-1a"))
	if err != nil {
		t.Fatalf("CreateFleet: %v", err)
	}
	id := out.Instances[0].InstanceIds[0]
	// Boot latency is 0 on newTestServer, so it's already running.

	_, err = client.ModifyInstanceAttribute(ctx, &ec2.ModifyInstanceAttributeInput{
		InstanceId:   aws.String(id),
		InstanceType: &ec2types.AttributeValue{Value: aws.String("m7g.2xlarge")},
	})
	if err == nil {
		t.Fatal("expected ModifyInstanceAttribute on a running instance to fail")
	}
	if got := errAWSCode(err); got != codeIncorrectInstanceState {
		t.Fatalf("error code = %q, want %q (full error: %v)", got, codeIncorrectInstanceState, err)
	}
}

func TestDescribeInstances_FilterByTagAndState(t *testing.T) {
	s := newTestServer(t)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	req := basicFleetInput("t3.micro", "us-test-1a")
	req.TargetCapacitySpecification.TotalTargetCapacity = aws.Int32(1)
	req.TagSpecifications = []ec2types.TagSpecification{
		{ResourceType: ec2types.ResourceTypeInstance, Tags: []ec2types.Tag{{Key: aws.String("env"), Value: aws.String("prod")}}},
	}
	out1, err := client.CreateFleet(ctx, req)
	if err != nil {
		t.Fatalf("CreateFleet 1: %v", err)
	}
	prodID := out1.Instances[0].InstanceIds[0]

	req2 := basicFleetInput("t3.micro", "us-test-1a")
	req2.TargetCapacitySpecification.TotalTargetCapacity = aws.Int32(1)
	req2.TagSpecifications = []ec2types.TagSpecification{
		{ResourceType: ec2types.ResourceTypeInstance, Tags: []ec2types.Tag{{Key: aws.String("env"), Value: aws.String("dev")}}},
	}
	out2, err := client.CreateFleet(ctx, req2)
	if err != nil {
		t.Fatalf("CreateFleet 2: %v", err)
	}
	devID := out2.Instances[0].InstanceIds[0]

	if _, err := client.StopInstances(ctx, &ec2.StopInstancesInput{InstanceIds: []string{devID}}); err != nil {
		t.Fatalf("StopInstances: %v", err)
	}

	// Filter by tag:env=prod should return only prodID.
	byTag, err := client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{
		Filters: []ec2types.Filter{{Name: aws.String("tag:env"), Values: []string{"prod"}}},
	})
	if err != nil {
		t.Fatalf("DescribeInstances by tag: %v", err)
	}
	gotIDs := flattenInstanceIDs(byTag.Reservations)
	if len(gotIDs) != 1 || gotIDs[0] != prodID {
		t.Fatalf("tag filter returned %v, want [%s]", gotIDs, prodID)
	}

	// Filter by instance-state-name=stopped should return only devID.
	byState, err := client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{
		Filters: []ec2types.Filter{{Name: aws.String("instance-state-name"), Values: []string{"stopped"}}},
	})
	if err != nil {
		t.Fatalf("DescribeInstances by state: %v", err)
	}
	gotIDs = flattenInstanceIDs(byState.Reservations)
	if len(gotIDs) != 1 || gotIDs[0] != devID {
		t.Fatalf("state filter returned %v, want [%s]", gotIDs, devID)
	}
}

func flattenInstanceIDs(reservations []ec2types.Reservation) []string {
	var ids []string
	for _, r := range reservations {
		for _, i := range r.Instances {
			ids = append(ids, aws.ToString(i.InstanceId))
		}
	}
	return ids
}

func TestSpotReclaim(t *testing.T) {
	s := newTestServer(t)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	req := &ec2.CreateFleetInput{
		Type: ec2types.FleetTypeInstant,
		TargetCapacitySpecification: &ec2types.TargetCapacitySpecificationRequest{
			TotalTargetCapacity:       aws.Int32(1),
			DefaultTargetCapacityType: ec2types.DefaultTargetCapacityTypeSpot,
		},
		LaunchTemplateConfigs: []ec2types.FleetLaunchTemplateConfigRequest{
			{
				Overrides: []ec2types.FleetLaunchTemplateOverridesRequest{
					{InstanceType: "t3.micro", AvailabilityZone: aws.String("us-test-1a")},
				},
			},
		},
	}
	out, err := client.CreateFleet(ctx, req)
	if err != nil {
		t.Fatalf("CreateFleet: %v", err)
	}
	id := out.Instances[0].InstanceIds[0]
	if got := out.Instances[0].Lifecycle; got != ec2types.InstanceLifecycleSpot {
		t.Fatalf("fleet instance lifecycle = %q, want spot", got)
	}

	s.ReclaimSpot(id)

	descOut, err := client.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: []string{id}})
	if err != nil {
		t.Fatalf("DescribeInstances: %v", err)
	}
	inst := descOut.Reservations[0].Instances[0]
	if string(inst.State.Name) != "terminated" {
		t.Fatalf("state after reclaim = %s, want terminated", inst.State.Name)
	}
	if inst.StateReason == nil || aws.ToString(inst.StateReason.Code) != stateReasonSpotReclaimed {
		t.Fatalf("stateReason after reclaim = %#v, want code %s", inst.StateReason, stateReasonSpotReclaimed)
	}
}

func TestTerminateInstances_NotFound(t *testing.T) {
	s := newTestServer(t)
	client := newEC2Client(t, s)
	ctx := testContext(t)

	_, err := client.TerminateInstances(ctx, &ec2.TerminateInstancesInput{InstanceIds: []string{"i-doesnotexist"}})
	if err == nil {
		t.Fatal("expected TerminateInstances of an unknown instance to fail")
	}
	if got := errAWSCode(err); got != codeInvalidInstanceIDNotFound {
		t.Fatalf("error code = %q, want %q", got, codeInvalidInstanceIDNotFound)
	}
}
