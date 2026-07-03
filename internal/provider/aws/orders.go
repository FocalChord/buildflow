package aws

import (
	"context"
	"fmt"
	"sort"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"

	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
)

// PlaceOrder implements controller.CloudPort: a single synchronous
// CreateFleet (Type=instant) call against one fallback-chain rung (N4),
// with one LaunchTemplateConfigs override carrying the order's chosen
// instance type and zone. Fills and failures are queued as CloudEvents for
// the next Events call, mirroring internal/sim/simcloud/simcloud.go's
// PlaceOrder exactly:
//
//   - zero instances launched: queue one CloudOrderFailed with Reason
//     "InsufficientInstanceCapacity" (the order book releases the whole ask
//     for fallback);
//   - partially filled: queue the fills AND a CloudOrderFailed with Reason
//     "partial fill" (the order book releases the remainder for fallback);
//   - a CreateFleet API error (throttling, validation, ...) is returned
//     directly, which the brain treats as an order failure and a breaker
//     hit — CreateFleet's per-instance ICE/errorSet accounting only
//     applies when the call itself succeeds.
func (p *Provider) PlaceOrder(ctx context.Context, o orderbook.Order) error {
	capacityType := ec2types.DefaultTargetCapacityTypeOnDemand
	if o.Pool.Lane == core.LaneSpot {
		capacityType = ec2types.DefaultTargetCapacityTypeSpot
	}

	input := &ec2.CreateFleetInput{
		Type: ec2types.FleetTypeInstant,
		TargetCapacitySpecification: &ec2types.TargetCapacitySpecificationRequest{
			TotalTargetCapacity:       awssdk.Int32(int32(o.Quantity)),
			DefaultTargetCapacityType: capacityType,
		},
		LaunchTemplateConfigs: []ec2types.FleetLaunchTemplateConfigRequest{
			{
				LaunchTemplateSpecification: p.launchTemplateSpec(),
				Overrides: []ec2types.FleetLaunchTemplateOverridesRequest{
					{
						InstanceType:     ec2types.InstanceType(o.Attempt.InstanceType),
						AvailabilityZone: awssdk.String(o.Attempt.Zone),
					},
				},
			},
		},
		TagSpecifications: []ec2types.TagSpecification{
			{
				ResourceType: ec2types.ResourceTypeInstance,
				Tags: []ec2types.Tag{
					{Key: awssdk.String(tagPool), Value: awssdk.String(o.Pool.String())},
					{Key: awssdk.String(tagOrder), Value: awssdk.String(string(o.ID))},
					{Key: awssdk.String(tagManaged), Value: awssdk.String("true")},
				},
			},
		},
	}

	out, err := p.ec2.CreateFleet(ctx, input)
	if err != nil {
		return fmt.Errorf("aws: CreateFleet: %w", err)
	}

	var ids []string
	for _, fi := range out.Instances {
		ids = append(ids, fi.InstanceIds...)
	}
	sort.Strings(ids)

	p.mu.Lock()
	for _, id := range ids {
		host := core.HostID(id)
		p.known[host] = hostObservation{pool: o.Pool, state: string(ec2types.InstanceStateNamePending)}
		p.queue = append(p.queue, controller.CloudEvent{
			Kind: controller.CloudFill, Pool: o.Pool, Order: o.ID, Host: host,
		})
	}
	if len(ids) < o.Quantity {
		reason := "partial fill"
		if len(ids) == 0 {
			reason = "InsufficientInstanceCapacity"
		}
		p.queue = append(p.queue, controller.CloudEvent{
			Kind: controller.CloudOrderFailed, Pool: o.Pool, Order: o.ID, Reason: reason,
		})
	}
	p.mu.Unlock()

	return nil
}

// launchTemplateSpec builds the launch template reference every
// CreateFleet override composes with, or nil if none is configured (see
// Config.LaunchTemplateID's doc comment).
func (p *Provider) launchTemplateSpec() *ec2types.FleetLaunchTemplateSpecificationRequest {
	if p.cfg.LaunchTemplateID == "" {
		return nil
	}
	version := p.cfg.LaunchTemplateVersion
	if version == "" {
		version = "$Latest"
	}
	return &ec2types.FleetLaunchTemplateSpecificationRequest{
		LaunchTemplateId: awssdk.String(p.cfg.LaunchTemplateID),
		Version:          awssdk.String(version),
	}
}

// CancelOrder implements controller.CloudPort. CreateFleet Type=instant is
// a synchronous, one-shot request: by the time PlaceOrder returns, AWS has
// already resolved every unit of requested capacity (filled or errored),
// so there is nothing left at the provider to cancel — the order book has
// already released the ask for whatever didn't fill. This mirrors
// simcloud.Cloud.CancelOrder exactly.
func (p *Provider) CancelOrder(context.Context, core.PoolKey, core.OrderID) error {
	return nil
}
