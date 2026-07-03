package aws

import (
	"context"
	"log/slog"
	"sort"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"

	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// snapshotTimeout bounds SnapshotHosts's internal DescribeInstances call.
// controller.CloudSnapshotter's SnapshotHosts has no context or error in
// its signature — it mirrors SimCloud's synchronous, in-memory
// implementation — so a real network call needs a bound of its own rather
// than risking an unbounded block during brain recovery (I5).
const snapshotTimeout = 30 * time.Second

// SnapshotHosts implements controller.CloudSnapshotter (I5 recovery): every
// non-terminated host this provider manages, deterministically ordered by
// host ID. A DescribeInstances failure cannot be surfaced through this
// error-free interface; it is logged and an empty snapshot returned, which
// the brain's recovery path treats as "no known hosts" and reconciles
// forward from there rather than blocking startup on a transient AWS
// error.
func (p *Provider) SnapshotHosts() []controller.HostRecord {
	ctx, cancel := context.WithTimeout(context.Background(), snapshotTimeout)
	defer cancel()

	instances, err := p.describeManaged(ctx)
	if err != nil {
		slog.Error("aws: SnapshotHosts DescribeInstances failed", "error", err)
		return nil
	}
	sort.Slice(instances, func(i, j int) bool {
		return awssdk.ToString(instances[i].InstanceId) < awssdk.ToString(instances[j].InstanceId)
	})

	var out []controller.HostRecord
	for _, inst := range instances {
		state, ok := hostStateOf(inst.State.Name)
		if !ok {
			continue
		}
		pool, ok := poolFromTags(inst.Tags)
		if !ok {
			continue
		}
		out = append(out, controller.HostRecord{
			Pool:  pool,
			Host:  core.HostID(awssdk.ToString(inst.InstanceId)),
			State: state,
		})
	}
	return out
}

// hostStateOf maps an EC2 instance-state-name onto core.HostState for the
// recovery snapshot: pending becomes HostBooting, running becomes
// HostActive, stopped becomes HostStopped. Every other state — including
// terminated and the transient shutting-down/stopping states — is skipped:
// SnapshotHosts lists non-terminated hosts (I5), and a host mid-transition
// resolves on the next poll.
func hostStateOf(name ec2types.InstanceStateName) (core.HostState, bool) {
	switch name {
	case ec2types.InstanceStateNamePending:
		return core.HostBooting, true
	case ec2types.InstanceStateNameRunning:
		return core.HostActive, true
	case ec2types.InstanceStateNameStopped:
		return core.HostStopped, true
	default:
		return "", false
	}
}
