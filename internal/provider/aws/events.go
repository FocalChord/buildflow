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
)

// stateReasonSpotReclaimed is the EC2 stateReason code AWS attaches to an
// instance terminated by spot reclamation (mirrored exactly by fakeaws).
const stateReasonSpotReclaimed = "Server.SpotInstanceTermination"

// Events implements controller.CloudPort. It first drains whatever
// PlaceOrder and the lifecycle methods queued since the last call, then
// polls DescribeInstances (filtered to tag:buildflow:managed=true) to
// detect state transitions AWS made on its own since the last poll —
// spot reclamation and unexpected host loss. Instances are always
// processed in ID-sorted order, so repeated runs against identical AWS
// state produce identical event ordering (I6 defense in depth).
func (p *Provider) Events(ctx context.Context) ([]controller.CloudEvent, error) {
	p.mu.Lock()
	drained := p.queue
	p.queue = nil
	p.mu.Unlock()

	observed, err := p.pollTransitions(ctx)
	if err != nil {
		return drained, fmt.Errorf("aws: poll instance state: %w", err)
	}
	return append(drained, observed...), nil
}

// pollTransitions describes every managed instance and folds each into the
// known-state map, returning the transition events implied by whatever
// changed since the last poll.
func (p *Provider) pollTransitions(ctx context.Context) ([]controller.CloudEvent, error) {
	instances, err := p.describeManaged(ctx)
	if err != nil {
		return nil, err
	}
	sort.Slice(instances, func(i, j int) bool {
		return awssdk.ToString(instances[i].InstanceId) < awssdk.ToString(instances[j].InstanceId)
	})

	p.mu.Lock()
	defer p.mu.Unlock()
	var events []controller.CloudEvent
	for _, inst := range instances {
		events = append(events, p.observeLocked(inst)...)
	}
	return events, nil
}

// observeLocked updates the known-state map for one described instance and
// returns any transition event it implies. Caller must hold p.mu.
//
// Only a transition into "terminated" or "shutting-down" counts as loss: a
// transition into "stopped" is deliberately excluded, because a stopped
// host is resumable warm inventory (feature 4), never lost — and this
// provider's own Stop records that transition itself (see lifecycle.go)
// rather than waiting to observe it here, so an intentional stop is never
// mistaken for CloudHostLost.
func (p *Provider) observeLocked(inst ec2types.Instance) []controller.CloudEvent {
	host := core.HostID(awssdk.ToString(inst.InstanceId))
	state := string(inst.State.Name)

	pool, ok := poolFromTags(inst.Tags)
	if !ok {
		return nil // not a recognizable Buildflow pool tag; ignore
	}

	prev, wasKnown := p.known[host]
	p.known[host] = hostObservation{pool: pool, state: state}
	if !wasKnown {
		return nil // first sighting: nothing to compare against
	}
	if isTerminalState(prev.state) {
		return nil // already reported terminal; never re-report
	}
	if !isTerminalState(state) {
		return nil // no transition of interest
	}

	if inst.StateReason != nil && awssdk.ToString(inst.StateReason.Code) == stateReasonSpotReclaimed {
		return []controller.CloudEvent{{
			Kind: controller.CloudSpotReclaim, Pool: pool, Host: host,
			Reason: reasonOf(inst.StateReason),
		}}
	}
	return []controller.CloudEvent{{
		Kind: controller.CloudHostLost, Pool: pool, Host: host,
		Reason: reasonOf(inst.StateReason),
	}}
}

func isTerminalState(s string) bool {
	return s == string(ec2types.InstanceStateNameTerminated) || s == string(ec2types.InstanceStateNameShuttingDown)
}

func reasonOf(r *ec2types.StateReason) string {
	if r == nil {
		return ""
	}
	return awssdk.ToString(r.Message)
}

// describeManaged returns every instance tagged buildflow:managed=true,
// paginating with NextToken until AWS reports no more pages. fakeaws does
// not implement pagination (it always returns everything in one page and
// leaves NextToken nil), so this loop runs once against contract tests;
// against real AWS it honors Config.PollLimit via MaxResults.
func (p *Provider) describeManaged(ctx context.Context) ([]ec2types.Instance, error) {
	var out []ec2types.Instance
	var nextToken *string
	for {
		resp, err := p.ec2.DescribeInstances(ctx, &ec2.DescribeInstancesInput{
			Filters:    []ec2types.Filter{{Name: awssdk.String("tag:" + tagManaged), Values: []string{"true"}}},
			MaxResults: p.maxResults(),
			NextToken:  nextToken,
		})
		if err != nil {
			return nil, fmt.Errorf("aws: DescribeInstances: %w", err)
		}
		for _, r := range resp.Reservations {
			out = append(out, r.Instances...)
		}
		if resp.NextToken == nil || awssdk.ToString(resp.NextToken) == "" {
			return out, nil
		}
		nextToken = resp.NextToken
	}
}

// maxResults renders Config.PollLimit into a DescribeInstances MaxResults
// pointer, or nil if unset. AWS documents 5 as the minimum page size.
func (p *Provider) maxResults() *int32 {
	if p.cfg.PollLimit <= 0 {
		return nil
	}
	n := int32(p.cfg.PollLimit)
	if n < 5 {
		n = 5
	}
	return awssdk.Int32(n)
}
