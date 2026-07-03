package aws

import (
	"context"
	"fmt"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/autoscaling"
	asgtypes "github.com/aws/aws-sdk-go-v2/service/autoscaling/types"

	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// EnsureScaleInProtection is the ASG reconciliation surface E2E-C requires
// beyond controller.CloudPort (called by ops tooling and startup
// reconciliation, not the brain's control loop). It protects every
// InService group member that isn't already protected, then verifies both
// guarantees actually hold — per-instance protection and the group-level
// NewInstancesProtectedFromScaleIn flag — because design §4.4's
// operational sharp edge is exactly this: "scale-in protection on, or the
// cloud kills builds behind your back."
//
// fakeaws's Auto Scaling surface has no UpdateAutoScalingGroup (see
// internal/provider/fakeaws/asg.go's action table), so this method cannot
// itself flip NewInstancesProtectedFromScaleIn — that flag is set at group
// creation and changed only via UpdateAutoScalingGroup, which is out of
// this package's scope exactly as it is out of fakeaws's. When the flag is
// off, EnsureScaleInProtection reports it as an actionable error instead of
// silently accepting a group that will launch future unprotected members.
func (p *Provider) EnsureScaleInProtection(ctx context.Context, asgName string) error {
	g, err := p.describeOneASG(ctx, asgName)
	if err != nil {
		return err
	}

	var toProtect []string
	for _, inst := range g.Instances {
		if inst.LifecycleState == asgtypes.LifecycleStateInService && !awssdk.ToBool(inst.ProtectedFromScaleIn) {
			toProtect = append(toProtect, awssdk.ToString(inst.InstanceId))
		}
	}
	if len(toProtect) > 0 {
		if _, err := p.asg.SetInstanceProtection(ctx, &autoscaling.SetInstanceProtectionInput{
			AutoScalingGroupName: awssdk.String(asgName),
			InstanceIds:          toProtect,
			ProtectedFromScaleIn: awssdk.Bool(true),
		}); err != nil {
			return fmt.Errorf("aws: SetInstanceProtection on %s: %w", asgName, err)
		}
	}

	verified, err := p.describeOneASG(ctx, asgName)
	if err != nil {
		return fmt.Errorf("aws: verify scale-in protection on %s: %w", asgName, err)
	}
	for _, inst := range verified.Instances {
		if inst.LifecycleState == asgtypes.LifecycleStateInService && !awssdk.ToBool(inst.ProtectedFromScaleIn) {
			return fmt.Errorf("aws: %s: instance %s still unprotected after SetInstanceProtection — "+
				"turn scale-in protection on, or the cloud kills builds behind your back (design §4.4)",
				asgName, awssdk.ToString(inst.InstanceId))
		}
	}
	if !awssdk.ToBool(verified.NewInstancesProtectedFromScaleIn) {
		return fmt.Errorf("aws: %s: NewInstancesProtectedFromScaleIn is false, so future instances join "+
			"unprotected — turn scale-in protection on, or the cloud kills builds behind your back (design §4.4)",
			asgName)
	}
	return nil
}

func (p *Provider) describeOneASG(ctx context.Context, name string) (asgtypes.AutoScalingGroup, error) {
	out, err := p.asg.DescribeAutoScalingGroups(ctx, &autoscaling.DescribeAutoScalingGroupsInput{
		AutoScalingGroupNames: []string{name},
	})
	if err != nil {
		return asgtypes.AutoScalingGroup{}, fmt.Errorf("aws: DescribeAutoScalingGroups %s: %w", name, err)
	}
	if len(out.AutoScalingGroups) != 1 {
		return asgtypes.AutoScalingGroup{}, fmt.Errorf("aws: auto scaling group %q not found", name)
	}
	return out.AutoScalingGroups[0], nil
}

// TerminateWithDecrement terminates a single Auto Scaling group member and
// shrinks the group's desired capacity to match — the ASG reconciliation
// surface E2E-C requires beyond controller.CloudPort. N2: the receipt is
// spent before any AWS call (see Terminate's doc comment in lifecycle.go).
func (p *Provider) TerminateWithDecrement(ctx context.Context, host core.HostID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.TerminateHost, host); err != nil {
		return fmt.Errorf("aws: terminate-with-decrement %s refused: %w", host, err)
	}
	if _, err := p.asg.TerminateInstanceInAutoScalingGroup(ctx, &autoscaling.TerminateInstanceInAutoScalingGroupInput{
		InstanceId:                     awssdk.String(string(host)),
		ShouldDecrementDesiredCapacity: awssdk.Bool(true),
	}); err != nil {
		return fmt.Errorf("aws: TerminateInstanceInAutoScalingGroup %s: %w", host, err)
	}
	p.mu.Lock()
	if obs, ok := p.known[host]; ok {
		obs.state = "terminated"
		p.known[host] = obs
	}
	p.mu.Unlock()
	return nil
}
