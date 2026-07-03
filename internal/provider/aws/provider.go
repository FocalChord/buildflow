// Package aws is Buildflow's v1 cloud provider (goal.md §4): an
// implementation of controller.CloudPort and controller.CloudSnapshotter on
// aws-sdk-go-v2, for a single AWS region.
//
// It is the real-world twin of internal/sim/simcloud: the brain drives both
// through the identical controller.CloudPort interface, so every fallback,
// windup-prevention, and N2 guard behavior exercised in simulation applies
// unchanged here. Where a design choice in this package mirrors simcloud's
// behavior on purpose (partial-fill semantics, ICE-vs-partial-fill order
// failure reasons, CancelOrder's no-op), the doc comment says so explicitly
// and points at internal/sim/simcloud/simcloud.go.
//
// Every instance this provider launches carries three tags that make it
// self-describing to reconciliation and recovery (I5): buildflow:pool
// round-trips a core.PoolKey through its String() form ("cell/4x/arm64/
// ondemand"), buildflow:order records the order.Book order that launched
// it, and buildflow:managed="true" scopes every DescribeInstances
// reconciliation call to hosts this provider owns — so a shared AWS account
// with other tenants' instances never leaks into Buildflow's view of the
// world.
package aws

import (
	"context"
	"errors"
	"fmt"
	"sync"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/autoscaling"
	"github.com/aws/aws-sdk-go-v2/service/ec2"

	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// Config configures a Provider for a single AWS region.
type Config struct {
	// Region is the AWS region every client call targets.
	Region string
	// BaseEndpoint overrides the EC2/Auto Scaling service endpoint. Tests
	// point it at an in-process fakeaws.Server; the empty string (the
	// production default) leaves the SDK's normal endpoint resolution in
	// place, i.e. real AWS.
	BaseEndpoint string
	// Credentials supplies the credential provider. nil defers to the
	// SDK's own resolution (real deployments); tests pass a static
	// provider (credentials.NewStaticCredentialsProvider).
	Credentials awssdk.CredentialsProvider
	// Retryer overrides the SDK retry policy. nil (the production default)
	// uses retry.NewStandard() with the SDK's own defaults. Tests override
	// this with a fast, tightly bounded backoff so throttle-retry contract
	// tests run in milliseconds instead of the several real seconds the
	// SDK's default throttle backoff (which always starts near 1s) would
	// otherwise take — the retry *policy* under test is the SDK's, not
	// this package's, so shortening its clock changes no behavior under
	// test, only its wall-clock cost.
	Retryer func() awssdk.Retryer
	// PollLimit bounds instances returned per DescribeInstances page via
	// MaxResults. 0 leaves pagination at the SDK/provider default. Best
	// effort: fakeaws does not implement DescribeInstances pagination, so
	// contract tests cannot observe this field's effect; it is honored
	// against real AWS.
	PollLimit int
	// LaunchTemplateID and LaunchTemplateVersion identify the base launch
	// template every CreateFleet call's LaunchTemplateConfigs[0] composes
	// with (InstanceType and AvailabilityZone are overridden per order;
	// everything else — AMI, security groups, IAM profile, user data —
	// comes from the template). Real AWS requires a launch template
	// reference on every CreateFleet call; fakeaws does not model launch
	// templates at all (see fakeaws.Server.SetGroupInstanceType's doc
	// comment for why) and ignores this field entirely, so it is optional
	// for contract tests and required for live use (E2E-C). If
	// LaunchTemplateVersion is empty, "$Latest" is used.
	LaunchTemplateID      string
	LaunchTemplateVersion string
	// TypeByPool maps a core.PoolKey.String() to the preferred instance
	// type for stopped-host resume mutation (design §4.1, Depot's
	// stopped-instance trick): Start consults it to decide whether
	// ModifyInstanceAttribute is needed, while the instance is stopped,
	// before StartInstances.
	TypeByPool map[string]string
}

// Provider implements controller.CloudPort and controller.CloudSnapshotter
// on aws-sdk-go-v2 for one AWS region (feature 3: the AWS Host Acquirer).
type Provider struct {
	cfg Config
	ec2 *ec2.Client
	asg *autoscaling.Client

	// mu guards queue and known: PlaceOrder, the lifecycle methods, and
	// Events may all be driven from goroutines other than the single
	// control loop in tests (and SnapshotHosts is called with no
	// synchronization guarantee from its interface at all), so this
	// package does not lean on "single control loop" the way orderbook
	// and contracts.Guard do.
	mu    sync.Mutex
	queue []controller.CloudEvent
	known map[core.HostID]hostObservation
}

// hostObservation is this provider's last-known state for one host,
// maintained across Events polls so state-transition detection (newly
// terminated/reclaimed) only fires once per transition (see events.go).
type hostObservation struct {
	pool  core.PoolKey
	state string // an ec2types.InstanceStateName value, kept as string to avoid import cycles in this file
}

// New builds a Provider's EC2 and Auto Scaling clients for cfg.Region,
// applying cfg.BaseEndpoint (fakeaws in tests, real AWS otherwise) and
// cfg.Retryer (the SDK's standard retryer by default). It resolves
// cfg.Credentials once up front, via ctx, so a bad credential provider
// fails construction instead of surfacing as a mysterious error on the
// first API call.
func New(ctx context.Context, cfg Config) (*Provider, error) {
	if cfg.Region == "" {
		return nil, errors.New("aws: Config.Region is required")
	}
	if cfg.Credentials != nil {
		if _, err := cfg.Credentials.Retrieve(ctx); err != nil {
			return nil, fmt.Errorf("aws: resolve credentials: %w", err)
		}
	}

	retryer := cfg.Retryer
	if retryer == nil {
		retryer = func() awssdk.Retryer { return retry.NewStandard() }
	}
	base := awssdk.Config{
		Region:      cfg.Region,
		Credentials: cfg.Credentials,
		Retryer:     retryer,
	}

	ec2Client := ec2.NewFromConfig(base, func(o *ec2.Options) {
		if cfg.BaseEndpoint != "" {
			o.BaseEndpoint = awssdk.String(cfg.BaseEndpoint)
		}
	})
	asgClient := autoscaling.NewFromConfig(base, func(o *autoscaling.Options) {
		if cfg.BaseEndpoint != "" {
			o.BaseEndpoint = awssdk.String(cfg.BaseEndpoint)
		}
	})

	return &Provider{
		cfg:   cfg,
		ec2:   ec2Client,
		asg:   asgClient,
		known: make(map[core.HostID]hostObservation),
	}, nil
}
