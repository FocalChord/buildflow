package aws

import (
	"context"
	"fmt"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"

	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// Terminate implements controller.CloudPort.
//
// N2: the receipt is spent before any AWS call — contracts.Spend either
// consumes a valid, matching, unexpired receipt or returns an error, and
// only in the former case does this method ever reach the network. A nil
// or mismatched receipt never results in a TerminateInstances call.
func (p *Provider) Terminate(ctx context.Context, pool core.PoolKey, host core.HostID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.TerminateHost, host); err != nil {
		return fmt.Errorf("aws: terminate %s refused: %w", host, err)
	}
	if _, err := p.ec2.TerminateInstances(ctx, &ec2.TerminateInstancesInput{
		InstanceIds: []string{string(host)},
	}); err != nil {
		return fmt.Errorf("aws: TerminateInstances %s: %w", host, err)
	}
	p.mu.Lock()
	p.known[host] = hostObservation{pool: pool, state: string(ec2types.InstanceStateNameTerminated)}
	p.mu.Unlock()
	return nil
}

// Stop implements controller.CloudPort. N2 draws no distinction between
// destroying and parking an empty host: the same TerminateHost action and
// the same Spend-before-call boundary apply (see Terminate's doc comment).
func (p *Provider) Stop(ctx context.Context, pool core.PoolKey, host core.HostID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.TerminateHost, host); err != nil {
		return fmt.Errorf("aws: stop %s refused: %w", host, err)
	}
	if _, err := p.ec2.StopInstances(ctx, &ec2.StopInstancesInput{
		InstanceIds: []string{string(host)},
	}); err != nil {
		return fmt.Errorf("aws: StopInstances %s: %w", host, err)
	}
	// Record the stop ourselves instead of waiting for the next poll: a
	// stopped host is resumable warm inventory (feature 4), never "lost",
	// so pollTransitions (events.go) must never see a running→stopped edge
	// and mistake it for CloudHostLost.
	p.mu.Lock()
	p.known[host] = hostObservation{pool: pool, state: string(ec2types.InstanceStateNameStopped)}
	p.mu.Unlock()
	return nil
}

// Start implements controller.CloudPort: stopped-host resume, mutating the
// instance type first when the pool's preferred type (Config.TypeByPool)
// has drifted from what this host is currently sized as, then starting it
// (design §4.1, Depot's stopped-instance trick — boot once to warm state,
// stop, then on demand mutate the instance type to match and start in
// seconds). ModifyInstanceAttribute's InstanceType attribute is only valid
// while the instance is stopped, so the mutation must precede
// StartInstances, never follow it.
func (p *Provider) Start(ctx context.Context, pool core.PoolKey, host core.HostID) error {
	if pref, ok := p.cfg.TypeByPool[pool.String()]; ok && pref != "" {
		cur, err := p.currentInstanceType(ctx, host)
		if err != nil {
			return fmt.Errorf("aws: resolve current instance type for %s: %w", host, err)
		}
		if cur != pref {
			if _, err := p.ec2.ModifyInstanceAttribute(ctx, &ec2.ModifyInstanceAttributeInput{
				InstanceId:   awssdk.String(string(host)),
				InstanceType: &ec2types.AttributeValue{Value: awssdk.String(pref)},
			}); err != nil {
				return fmt.Errorf("aws: mutate instance type %s->%s on %s: %w", cur, pref, host, err)
			}
		}
	}
	if _, err := p.ec2.StartInstances(ctx, &ec2.StartInstancesInput{
		InstanceIds: []string{string(host)},
	}); err != nil {
		return fmt.Errorf("aws: StartInstances %s: %w", host, err)
	}
	p.mu.Lock()
	p.known[host] = hostObservation{pool: pool, state: string(ec2types.InstanceStateNamePending)}
	p.mu.Unlock()
	return nil
}

// currentInstanceType looks up host's live instance type.
func (p *Provider) currentInstanceType(ctx context.Context, host core.HostID) (string, error) {
	out, err := p.ec2.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: []string{string(host)}})
	if err != nil {
		return "", fmt.Errorf("aws: DescribeInstances %s: %w", host, err)
	}
	for _, r := range out.Reservations {
		for _, inst := range r.Instances {
			return string(inst.InstanceType), nil
		}
	}
	return "", fmt.Errorf("aws: instance %s not found", host)
}
