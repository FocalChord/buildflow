package fakeaws

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/autoscaling"
	asgtypes "github.com/aws/aws-sdk-go-v2/service/autoscaling/types"
)

func createTestGroup(t *testing.T, s *Server, client *autoscaling.Client, name, instanceType string, azs []string, minSize, maxSize, desired int32) {
	t.Helper()
	ctx := testContext(t)
	_, err := client.CreateAutoScalingGroup(ctx, &autoscaling.CreateAutoScalingGroupInput{
		AutoScalingGroupName: aws.String(name),
		MinSize:              aws.Int32(minSize),
		MaxSize:              aws.Int32(maxSize),
		DesiredCapacity:      aws.Int32(desired),
		AvailabilityZones:    azs,
		LaunchTemplate: &asgtypes.LaunchTemplateSpecification{
			LaunchTemplateName: aws.String(name + "-lt"),
			Version:            aws.String("$Latest"),
		},
	})
	if err != nil {
		t.Fatalf("CreateAutoScalingGroup: %v", err)
	}
	// The fake does not model launch templates (see Server.SetGroupInstanceType
	// doc comment for the scope cut); tests attach the group's instance type
	// out of band, the way SetGroupInstanceType is designed to be used.
	s.SetGroupInstanceType(name, instanceType)
}

func describeGroup(t *testing.T, client *autoscaling.Client, name string) asgtypes.AutoScalingGroup {
	t.Helper()
	ctx := testContext(t)
	out, err := client.DescribeAutoScalingGroups(ctx, &autoscaling.DescribeAutoScalingGroupsInput{
		AutoScalingGroupNames: []string{name},
	})
	if err != nil {
		t.Fatalf("DescribeAutoScalingGroups: %v", err)
	}
	if len(out.AutoScalingGroups) != 1 {
		t.Fatalf("expected exactly 1 group named %s, got %d", name, len(out.AutoScalingGroups))
	}
	return out.AutoScalingGroups[0]
}

func TestASG_CreateGrowShrinkProtection(t *testing.T) {
	s := newTestServer(t)
	client := newASGClient(t, s)
	ctx := testContext(t)

	createTestGroup(t, s, client, "web", "t3.micro", []string{"us-test-1a", "us-test-1b"}, 0, 10, 0)

	// Grow to 4.
	if _, err := client.SetDesiredCapacity(ctx, &autoscaling.SetDesiredCapacityInput{
		AutoScalingGroupName: aws.String("web"),
		DesiredCapacity:      aws.Int32(4),
	}); err != nil {
		t.Fatalf("SetDesiredCapacity(4): %v", err)
	}

	g := describeGroup(t, client, "web")
	if aws.ToInt32(g.DesiredCapacity) != 4 {
		t.Fatalf("DesiredCapacity = %d, want 4", aws.ToInt32(g.DesiredCapacity))
	}
	if len(g.Instances) != 4 {
		t.Fatalf("Instances = %d, want 4", len(g.Instances))
	}
	for _, inst := range g.Instances {
		if inst.LifecycleState != asgtypes.LifecycleStateInService {
			t.Fatalf("instance %s lifecycle state = %s, want InService", aws.ToString(inst.InstanceId), inst.LifecycleState)
		}
		if inst.ProtectedFromScaleIn == nil || *inst.ProtectedFromScaleIn {
			t.Fatalf("instance %s should not be protected by default", aws.ToString(inst.InstanceId))
		}
	}

	// Round-robin across AZs: with 4 instances over 2 AZs, expect 2 in each.
	azCounts := map[string]int{}
	ids := make([]string, 0, len(g.Instances))
	for _, inst := range g.Instances {
		azCounts[aws.ToString(inst.AvailabilityZone)]++
		ids = append(ids, aws.ToString(inst.InstanceId))
	}
	if azCounts["us-test-1a"] != 2 || azCounts["us-test-1b"] != 2 {
		t.Fatalf("expected 2/2 AZ split from round-robin fill, got %v", azCounts)
	}

	// Protect two instances, then shrink to 0: only the unprotected two
	// should be terminated, and desired should reflect that reality (2), not
	// the requested 0.
	protectIDs := ids[:2]
	if _, err := client.SetInstanceProtection(ctx, &autoscaling.SetInstanceProtectionInput{
		AutoScalingGroupName: aws.String("web"),
		InstanceIds:          protectIDs,
		ProtectedFromScaleIn: aws.Bool(true),
	}); err != nil {
		t.Fatalf("SetInstanceProtection: %v", err)
	}

	if _, err := client.SetDesiredCapacity(ctx, &autoscaling.SetDesiredCapacityInput{
		AutoScalingGroupName: aws.String("web"),
		DesiredCapacity:      aws.Int32(0),
	}); err != nil {
		t.Fatalf("SetDesiredCapacity(0): %v", err)
	}

	g2 := describeGroup(t, client, "web")
	if len(g2.Instances) != 2 {
		t.Fatalf("after shrink, Instances = %d, want 2 (the protected ones)", len(g2.Instances))
	}
	for _, inst := range g2.Instances {
		found := false
		for _, p := range protectIDs {
			if aws.ToString(inst.InstanceId) == p {
				found = true
			}
		}
		if !found {
			t.Fatalf("surviving instance %s was not one of the protected instances", aws.ToString(inst.InstanceId))
		}
	}
	if aws.ToInt32(g2.DesiredCapacity) != 2 {
		t.Fatalf("DesiredCapacity after protection-limited shrink = %d, want 2 (actual achievable count)", aws.ToInt32(g2.DesiredCapacity))
	}
	if got := s.Terminated(); got != 2 {
		t.Fatalf("Terminated() = %d, want 2", got)
	}
}

func TestASG_TerminateInstanceInGroup_DecrementAndProtectedRefusal(t *testing.T) {
	s := newTestServer(t)
	client := newASGClient(t, s)
	ctx := testContext(t)

	createTestGroup(t, s, client, "workers", "c7g.large", []string{"us-test-1a"}, 0, 10, 2)
	if _, err := client.SetDesiredCapacity(ctx, &autoscaling.SetDesiredCapacityInput{
		AutoScalingGroupName: aws.String("workers"),
		DesiredCapacity:      aws.Int32(2),
	}); err != nil {
		t.Fatalf("SetDesiredCapacity: %v", err)
	}
	g := describeGroup(t, client, "workers")
	if len(g.Instances) != 2 {
		t.Fatalf("setup: expected 2 instances, got %d", len(g.Instances))
	}
	victim := aws.ToString(g.Instances[0].InstanceId)
	survivor := aws.ToString(g.Instances[1].InstanceId)

	// Protect the survivor, then confirm terminating it is refused.
	if _, err := client.SetInstanceProtection(ctx, &autoscaling.SetInstanceProtectionInput{
		AutoScalingGroupName: aws.String("workers"),
		InstanceIds:          []string{survivor},
		ProtectedFromScaleIn: aws.Bool(true),
	}); err != nil {
		t.Fatalf("SetInstanceProtection: %v", err)
	}
	_, err := client.TerminateInstanceInAutoScalingGroup(ctx, &autoscaling.TerminateInstanceInAutoScalingGroupInput{
		InstanceId:                     aws.String(survivor),
		ShouldDecrementDesiredCapacity: aws.Bool(false),
	})
	if err == nil {
		t.Fatal("expected TerminateInstanceInAutoScalingGroup on a protected instance to be refused")
	}
	if got := errAWSCode(err); got != codeValidationError {
		t.Fatalf("error code = %q, want %q", got, codeValidationError)
	}

	// Terminating the unprotected victim with decrement should succeed and
	// reduce desired capacity.
	out, err := client.TerminateInstanceInAutoScalingGroup(ctx, &autoscaling.TerminateInstanceInAutoScalingGroupInput{
		InstanceId:                     aws.String(victim),
		ShouldDecrementDesiredCapacity: aws.Bool(true),
	})
	if err != nil {
		t.Fatalf("TerminateInstanceInAutoScalingGroup: %v", err)
	}
	if out.Activity == nil || string(out.Activity.StatusCode) == "" {
		t.Fatalf("expected a populated Activity in the response, got %#v", out.Activity)
	}
	if string(out.Activity.StatusCode) != "Successful" {
		t.Fatalf("Activity.StatusCode = %s, want Successful", out.Activity.StatusCode)
	}

	g2 := describeGroup(t, client, "workers")
	if len(g2.Instances) != 1 {
		t.Fatalf("after terminate, Instances = %d, want 1", len(g2.Instances))
	}
	if aws.ToString(g2.Instances[0].InstanceId) != survivor {
		t.Fatalf("surviving instance = %s, want %s", aws.ToString(g2.Instances[0].InstanceId), survivor)
	}
	if aws.ToInt32(g2.DesiredCapacity) != 1 {
		t.Fatalf("DesiredCapacity after decrementing terminate = %d, want 1", aws.ToInt32(g2.DesiredCapacity))
	}
}

func TestASG_SetDesiredCapacity_ICE_StillSucceedsWithReducedActual(t *testing.T) {
	s := newTestServer(t)
	client := newASGClient(t, s)
	ctx := testContext(t)

	createTestGroup(t, s, client, "ice-group", "m7g.xlarge", []string{"us-test-1a"}, 0, 10, 0)
	s.ICEAll("m7g.xlarge", true)

	if _, err := client.SetDesiredCapacity(ctx, &autoscaling.SetDesiredCapacityInput{
		AutoScalingGroupName: aws.String("ice-group"),
		DesiredCapacity:      aws.Int32(3),
	}); err != nil {
		t.Fatalf("SetDesiredCapacity under ICE should still succeed synchronously, got: %v", err)
	}

	g := describeGroup(t, client, "ice-group")
	if aws.ToInt32(g.DesiredCapacity) != 3 {
		t.Fatalf("DesiredCapacity = %d, want 3 (the call succeeds and records desired even though nothing could launch)", aws.ToInt32(g.DesiredCapacity))
	}
	if len(g.Instances) != 0 {
		t.Fatalf("Instances = %d, want 0 (every AZ is ICE'd)", len(g.Instances))
	}
}
