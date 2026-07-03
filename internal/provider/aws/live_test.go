//go:build e2e_aws

// This file exercises internal/provider/aws.Provider against real AWS. It
// compiles only under the e2e_aws build tag (go test -tags e2e_aws
// ./internal/provider/aws/...) and is never part of a default build, `go
// test ./...`, or CI: goal.md hard rule 5 requires that no default build,
// test, or e2e path need real cloud credentials, and this file is the one
// deliberate, clearly-fenced exception. Even under -tags e2e_aws it skips
// itself unless AWS_ACCESS_KEY_ID and the BUILDFLOW_TEST_* environment
// variables below are all set, so a plain `go test -tags e2e_aws ./...` in
// an environment without them still passes trivially.
package aws_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
	bfaws "github.com/buildflow-dev/buildflow/internal/provider/aws"
)

// TestLiveAWSSmoke launches one on-demand instance via CreateFleet, waits
// for its CloudFill event, then terminates it — a minimal round trip
// through the real AWS EC2 API, using the same Provider code path the
// fakeaws-backed contract tests in provider_test.go exercise.
func TestLiveAWSSmoke(t *testing.T) {
	if os.Getenv("AWS_ACCESS_KEY_ID") == "" {
		t.Skip("e2e_aws: AWS_ACCESS_KEY_ID not set; live AWS smoke test never runs by default or in CI")
	}
	region := envOrSkip(t, "AWS_REGION")
	launchTemplateID := envOrSkip(t, "BUILDFLOW_TEST_LAUNCH_TEMPLATE_ID")
	instanceType := envOrSkip(t, "BUILDFLOW_TEST_INSTANCE_TYPE")
	zone := envOrSkip(t, "BUILDFLOW_TEST_AZ")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	p, err := bfaws.New(ctx, bfaws.Config{
		Region:           region,
		LaunchTemplateID: launchTemplateID,
	})
	if err != nil {
		t.Fatalf("aws.New: %v", err)
	}

	pool := core.PoolKey{Cell: "smoke", Tier: core.Tier1x, Arch: core.ArchAMD64, Lane: core.LaneOnDemand}
	order := orderbook.Order{
		ID:       "smoke-1",
		Pool:     pool,
		Quantity: 1,
		Attempt:  orderbook.Attempt{InstanceType: instanceType, Zone: zone, Lane: core.LaneOnDemand},
	}
	if err := p.PlaceOrder(ctx, order); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}

	var host core.HostID
	deadline := time.Now().Add(2 * time.Minute)
	for host == "" {
		events, err := p.Events(ctx)
		if err != nil {
			t.Fatalf("Events: %v", err)
		}
		for _, e := range events {
			switch e.Kind {
			case controller.CloudFill:
				host = e.Host
			case controller.CloudOrderFailed:
				t.Fatalf("order failed: %s", e.Reason)
			}
		}
		if host != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no CloudFill event within 2 minutes")
		}
		time.Sleep(2 * time.Second)
	}

	t.Cleanup(func() {
		r := newReceipt(t, host)
		if err := p.Terminate(context.Background(), pool, host, r); err != nil {
			t.Errorf("cleanup Terminate(%s): %v", host, err)
		}
	})
}

func envOrSkip(t *testing.T, key string) string {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		t.Skipf("e2e_aws: %s not set", key)
	}
	return v
}
