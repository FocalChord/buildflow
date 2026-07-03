package aws

import (
	"fmt"
	"strconv"
	"strings"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"

	"github.com/buildflow-dev/buildflow/internal/core"
)

// Tag keys this provider reads and writes on every instance it launches.
const (
	// tagPool round-trips a core.PoolKey through its String() form
	// ("cell/4x/arm64/ondemand"), so reconciliation can recover which pool
	// a discovered instance belongs to without a side channel.
	tagPool = "buildflow:pool"
	// tagOrder records the order.Book order ID that launched the instance.
	tagOrder = "buildflow:order"
	// tagManaged scopes every reconciliation DescribeInstances call to
	// hosts this provider owns, so a shared AWS account never leaks
	// unrelated instances into Buildflow's view of the world.
	tagManaged = "buildflow:managed"
)

// poolFromTags recovers the core.PoolKey an instance was launched into from
// its buildflow:pool tag. ok is false if the tag is absent or malformed;
// callers treat that as "not one of ours" rather than guessing at intent.
func poolFromTags(tags []ec2types.Tag) (core.PoolKey, bool) {
	for _, t := range tags {
		if awssdk.ToString(t.Key) != tagPool {
			continue
		}
		k, err := parsePoolKey(awssdk.ToString(t.Value))
		if err != nil {
			return core.PoolKey{}, false
		}
		return k, true
	}
	return core.PoolKey{}, false
}

// parsePoolKey inverts core.PoolKey.String() ("cell/4x/arm64/ondemand").
// It lives in this package rather than core because round-tripping pool
// identity through an AWS tag is a concern specific to this provider:
// core.PoolKey.String() defines a stable rendering, not a parse contract
// the rest of the system needs.
func parsePoolKey(s string) (core.PoolKey, error) {
	parts := strings.SplitN(s, "/", 4)
	if len(parts) != 4 {
		return core.PoolKey{}, fmt.Errorf("aws: malformed pool tag %q: want cell/tier/arch/lane", s)
	}
	tier, err := parseTier(parts[1])
	if err != nil {
		return core.PoolKey{}, fmt.Errorf("aws: malformed pool tag %q: %w", s, err)
	}
	arch := core.Arch(parts[2])
	if arch != core.ArchAMD64 && arch != core.ArchARM64 {
		return core.PoolKey{}, fmt.Errorf("aws: malformed pool tag %q: unknown arch %q", s, parts[2])
	}
	lane := core.Lane(parts[3])
	if lane != core.LaneOnDemand && lane != core.LaneSpot {
		return core.PoolKey{}, fmt.Errorf("aws: malformed pool tag %q: unknown lane %q", s, parts[3])
	}
	return core.PoolKey{
		Cell: core.CellID(parts[0]),
		Tier: tier,
		Arch: arch,
		Lane: lane,
	}, nil
}

// parseTier inverts core.Tier.String() ("4x").
func parseTier(s string) (core.Tier, error) {
	n, err := strconv.Atoi(strings.TrimSuffix(s, "x"))
	if err != nil {
		return 0, fmt.Errorf("bad tier %q: %w", s, err)
	}
	t := core.Tier(n)
	if !t.Valid() {
		return 0, fmt.Errorf("invalid tier %d", n)
	}
	return t, nil
}
