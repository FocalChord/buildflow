package aws_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/autoscaling"

	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/orderbook"
	bfaws "github.com/buildflow-dev/buildflow/internal/provider/aws"
	"github.com/buildflow-dev/buildflow/internal/provider/fakeaws"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// --- test scaffolding ---

const (
	testAccessKey = "AKIAFAKEFAKEFAKEFAKE"
	testSecretKey = "fakesecret"
	testRegion    = "us-test-1"
)

// testRetryer returns a fast, tightly bounded retry policy so throttle
// contract tests run in milliseconds: see Config.Retryer's doc comment for
// why this changes only wall-clock cost, not the retry behavior under test.
func testRetryer() func() aws.Retryer {
	return func() aws.Retryer {
		return retry.NewStandard(func(o *retry.StandardOptions) {
			o.MaxAttempts = 3
			o.Backoff = retry.NewExponentialJitterBackoff(15 * time.Millisecond)
		})
	}
}

// newHarness starts a fresh fakeaws.Server with zero boot latency (tests
// that need to observe intermediate states use fakeaws directly) and
// builds a Provider pointed at it. tweak, if given, mutates the Config
// before construction (e.g. to set TypeByPool).
func newHarness(t *testing.T, tweak ...func(*bfaws.Config)) (*fakeaws.Server, *bfaws.Provider) {
	t.Helper()
	srv := fakeaws.New(fakeaws.WithBootLatency(0))
	srv.Start()
	t.Cleanup(srv.Close)

	cfg := bfaws.Config{
		Region:       testRegion,
		BaseEndpoint: srv.URL(),
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
		Retryer:      testRetryer(),
	}
	for _, fn := range tweak {
		fn(&cfg)
	}
	p, err := bfaws.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("aws.New: %v", err)
	}
	return srv, p
}

// testCtx returns a context bounded well under the test's own timeout, so
// a stuck call fails fast instead of hanging the suite.
func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func testPool(lane core.Lane) core.PoolKey {
	return core.PoolKey{Cell: "cell1", Tier: core.Tier4x, Arch: core.ArchARM64, Lane: lane}
}

// newASGClientForTest returns an autoscaling.Client pointed at srv's URL,
// used to set up Auto Scaling groups the way a real operator's tooling
// would, independent of the Provider under test.
func newASGClientForTest(url string) *autoscaling.Client {
	return autoscaling.NewFromConfig(aws.Config{
		Region:      testRegion,
		Credentials: credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
		Retryer:     testRetryer(),
	}, func(o *autoscaling.Options) { o.BaseEndpoint = aws.String(url) })
}

// fakeView is a minimal contracts.PlacementView: every host it knows about
// is empty, which is all a TerminateHost authorization needs.
type fakeView struct{ hosts map[core.HostID][]core.Step }

func (v *fakeView) StepsOn(h core.HostID) []core.Step { return v.hosts[h] }
func (v *fakeView) HostExists(h core.HostID) bool     { _, ok := v.hosts[h]; return ok }

type fakeBudget map[core.StepID]int

func (b fakeBudget) RemainingRequeues(s core.StepID) int { return b[s] }

// newReceipt mints and redeems a real contracts.Receipt authorizing
// TerminateHost on host, via a throwaway Guard whose placement view
// reports host as known and empty — the N2 boundary tests need a receipt
// contracts.Spend actually accepts, not a hand-built stand-in (Receipt's
// fields are unexported precisely to prevent that).
func newReceipt(t *testing.T, host core.HostID) *contracts.Receipt {
	t.Helper()
	clk := clock.NewVirtual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	var buf bytes.Buffer
	rec := recorder.NewStream(clk, &buf)
	view := &fakeView{hosts: map[core.HostID][]core.Step{host: nil}}
	g := contracts.NewGuard(clk, view, fakeBudget{}, rec, contracts.Capabilities{})
	tk, err := g.AuthorizeHostTermination(host)
	if err != nil {
		t.Fatalf("AuthorizeHostTermination(%s): %v", host, err)
	}
	r, err := g.Redeem(tk)
	if err != nil {
		t.Fatalf("Redeem: %v", err)
	}
	return r
}

// --- PlaceOrder / Events happy path ---

func TestPlaceOrder_HappyPath(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	pk := testPool(core.LaneOnDemand)
	order := orderbook.Order{
		ID:       "order-1",
		Pool:     pk,
		Quantity: 3,
		Attempt:  orderbook.Attempt{InstanceType: "m7g.xlarge", Zone: "us-test-1a", Lane: core.LaneOnDemand},
	}
	if err := p.PlaceOrder(ctx, order); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}

	events, err := p.Events(ctx)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	seen := map[core.HostID]bool{}
	for _, e := range events {
		if e.Kind != controller.CloudFill {
			t.Fatalf("unexpected event %+v, want only CloudFill", e)
		}
		if e.Pool != pk || e.Order != order.ID {
			t.Fatalf("fill event pool/order = %+v/%v, want %+v/%v", e.Pool, e.Order, pk, order.ID)
		}
		seen[e.Host] = true
	}
	if len(seen) != 3 {
		t.Fatalf("distinct fill hosts = %d, want 3 (events: %+v)", len(seen), events)
	}
	if got := srv.Launched(); got != 3 {
		t.Fatalf("Launched() = %d, want 3", got)
	}

	hosts := p.SnapshotHosts()
	if len(hosts) != 3 {
		t.Fatalf("SnapshotHosts = %d, want 3", len(hosts))
	}
	for _, h := range hosts {
		if h.Pool != pk {
			t.Fatalf("snapshot host %s pool = %+v, want %+v", h.Host, h.Pool, pk)
		}
		if h.State != core.HostActive {
			t.Fatalf("snapshot host %s state = %v, want HostActive (boot latency is 0)", h.Host, h.State)
		}
		if !seen[h.Host] {
			t.Fatalf("snapshot host %s was not one of the fill hosts", h.Host)
		}
	}
}

// --- ICE: zero fill ---

func TestPlaceOrder_ICE_ZeroFill(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	pk := testPool(core.LaneOnDemand)
	srv.SetICE("m7g.xlarge", "us-test-1a", true)

	order := orderbook.Order{
		ID:       "order-ice",
		Pool:     pk,
		Quantity: 2,
		Attempt:  orderbook.Attempt{InstanceType: "m7g.xlarge", Zone: "us-test-1a", Lane: core.LaneOnDemand},
	}
	if err := p.PlaceOrder(ctx, order); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	events, err := p.Events(ctx)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("events = %+v, want exactly 1 order-failed event", events)
	}
	e := events[0]
	if e.Kind != controller.CloudOrderFailed || e.Reason != "InsufficientInstanceCapacity" {
		t.Fatalf("event = %+v, want CloudOrderFailed/InsufficientInstanceCapacity", e)
	}
	if e.Pool != pk || e.Order != order.ID {
		t.Fatalf("event pool/order = %+v/%v, want %+v/%v", e.Pool, e.Order, pk, order.ID)
	}
	if got := srv.Launched(); got != 0 {
		t.Fatalf("Launched() = %d, want 0", got)
	}
}

// --- partial fill ---

func TestPlaceOrder_PartialFill(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	srv.SetPartialFillLimit(2)
	pk := testPool(core.LaneOnDemand)

	order := orderbook.Order{
		ID:       "order-partial",
		Pool:     pk,
		Quantity: 5,
		Attempt:  orderbook.Attempt{InstanceType: "c7g.large", Zone: "us-test-1a", Lane: core.LaneOnDemand},
	}
	if err := p.PlaceOrder(ctx, order); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	events, err := p.Events(ctx)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	var fills, failed int
	for _, e := range events {
		switch e.Kind {
		case controller.CloudFill:
			fills++
		case controller.CloudOrderFailed:
			failed++
			if e.Reason != "partial fill" {
				t.Fatalf("order-failed reason = %q, want %q", e.Reason, "partial fill")
			}
		default:
			t.Fatalf("unexpected event kind %v", e.Kind)
		}
	}
	if fills != 2 {
		t.Fatalf("fills = %d, want 2 (events: %+v)", fills, events)
	}
	if failed != 1 {
		t.Fatalf("order-failed count = %d, want 1 (events: %+v)", failed, events)
	}
	if got := srv.Launched(); got != 2 {
		t.Fatalf("Launched() = %d, want 2", got)
	}
}

// --- throttle ---

func TestPlaceOrder_ThrottleExhaustsRetries(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	srv.ThrottleNext("CreateFleet", 10) // far more than MaxAttempts (3) can absorb

	order := orderbook.Order{
		ID: "order-throttle-exhaust", Pool: testPool(core.LaneOnDemand), Quantity: 1,
		Attempt: orderbook.Attempt{InstanceType: "t3.micro", Zone: "us-test-1a", Lane: core.LaneOnDemand},
	}
	if err := p.PlaceOrder(ctx, order); err == nil {
		t.Fatal("expected PlaceOrder to fail once SDK retries are exhausted")
	}
}

func TestPlaceOrder_ThrottleThenSuccess(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	srv.ThrottleNext("CreateFleet", 1) // one throttle, well within MaxAttempts

	order := orderbook.Order{
		ID: "order-throttle-absorbed", Pool: testPool(core.LaneOnDemand), Quantity: 1,
		Attempt: orderbook.Attempt{InstanceType: "t3.micro", Zone: "us-test-1a", Lane: core.LaneOnDemand},
	}
	if err := p.PlaceOrder(ctx, order); err != nil {
		t.Fatalf("expected the SDK's own retry to absorb a single throttle, got: %v", err)
	}
	if got := srv.CallCount("CreateFleet"); got != 2 {
		t.Fatalf("CallCount(CreateFleet) = %d, want 2 (1 throttled + 1 success)", got)
	}
}

// --- N2 boundary ---

func TestTerminate_NilReceiptRefused(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	if err := p.Terminate(ctx, testPool(core.LaneOnDemand), "i-doesnotmatter", nil); err == nil {
		t.Fatal("expected Terminate with a nil receipt to be refused")
	}
	if got := srv.Terminated(); got != 0 {
		t.Fatalf("Terminated() = %d, want 0", got)
	}
	if got := srv.CallCount("TerminateInstances"); got != 0 {
		t.Fatalf("CallCount(TerminateInstances) = %d, want 0 (N2: no AWS call on refusal)", got)
	}
}

func TestStop_NilReceiptRefused(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	if err := p.Stop(ctx, testPool(core.LaneOnDemand), "i-doesnotmatter", nil); err == nil {
		t.Fatal("expected Stop with a nil receipt to be refused")
	}
	if got := srv.CallCount("StopInstances"); got != 0 {
		t.Fatalf("CallCount(StopInstances) = %d, want 0 (N2: no AWS call on refusal)", got)
	}
}

func TestTerminate_ValidReceipt(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	pk := testPool(core.LaneOnDemand)
	order := orderbook.Order{
		ID: "order-term", Pool: pk, Quantity: 1,
		Attempt: orderbook.Attempt{InstanceType: "t3.micro", Zone: "us-test-1a", Lane: core.LaneOnDemand},
	}
	if err := p.PlaceOrder(ctx, order); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	events, err := p.Events(ctx)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(events) != 1 || events[0].Kind != controller.CloudFill {
		t.Fatalf("events = %+v, want exactly one fill", events)
	}
	host := events[0].Host

	r := newReceipt(t, host)
	if err := p.Terminate(ctx, pk, host, r); err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	if got := srv.Terminated(); got != 1 {
		t.Fatalf("Terminated() = %d, want 1", got)
	}
}

// --- stop -> mutate -> start (warm resume, design §4.1) ---

func TestStopMutateStart(t *testing.T) {
	pk := testPool(core.LaneOnDemand)
	srv, p := newHarness(t, func(c *bfaws.Config) {
		c.TypeByPool = map[string]string{pk.String(): "m7g.2xlarge"}
	})
	ctx := testCtx(t)

	order := orderbook.Order{
		ID: "order-resume", Pool: pk, Quantity: 1,
		Attempt: orderbook.Attempt{InstanceType: "t3.micro", Zone: "us-test-1a", Lane: core.LaneOnDemand},
	}
	if err := p.PlaceOrder(ctx, order); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	events, err := p.Events(ctx)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(events) != 1 || events[0].Kind != controller.CloudFill {
		t.Fatalf("events = %+v, want exactly one fill", events)
	}
	host := events[0].Host

	r := newReceipt(t, host)
	if err := p.Stop(ctx, pk, host, r); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if state := instanceState(srv, host); state != fakeaws.StateStopped {
		t.Fatalf("state after Stop = %s, want stopped", state)
	}

	if err := p.Start(ctx, pk, host); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := instanceType(srv, host); got != "m7g.2xlarge" {
		t.Fatalf("instance type after Start = %q, want m7g.2xlarge (warm-resume mutation)", got)
	}
	if state := instanceState(srv, host); state != fakeaws.StateRunning && state != fakeaws.StatePending {
		t.Fatalf("state after Start = %s, want pending or running", state)
	}
}

func instanceState(srv *fakeaws.Server, host core.HostID) fakeaws.InstanceState {
	for _, inst := range srv.Instances() {
		if inst.ID == string(host) {
			return inst.State
		}
	}
	return ""
}

func instanceType(srv *fakeaws.Server, host core.HostID) string {
	for _, inst := range srv.Instances() {
		if inst.ID == string(host) {
			return inst.InstanceType
		}
	}
	return ""
}

// --- spot reclaim ---

func TestEvents_SpotReclaim(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	pk := testPool(core.LaneSpot)

	order := orderbook.Order{
		ID: "order-spot", Pool: pk, Quantity: 1,
		Attempt: orderbook.Attempt{InstanceType: "t3.micro", Zone: "us-test-1a", Lane: core.LaneSpot},
	}
	if err := p.PlaceOrder(ctx, order); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}

	// Drain the fill and prime the provider's known-state map with a
	// "running" observation via poll, so the next poll can detect the
	// reclaim as a transition rather than a first sighting.
	events, err := p.Events(ctx)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	var host core.HostID
	for _, e := range events {
		if e.Kind == controller.CloudFill {
			host = e.Host
		}
	}
	if host == "" {
		t.Fatalf("no fill event: %+v", events)
	}

	srv.ReclaimSpot(string(host))

	events2, err := p.Events(ctx)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	var found bool
	for _, e := range events2 {
		if e.Kind == controller.CloudSpotReclaim && e.Host == host {
			found = true
			if e.Pool != pk {
				t.Fatalf("reclaim event pool = %+v, want %+v", e.Pool, pk)
			}
		}
	}
	if !found {
		t.Fatalf("expected a CloudSpotReclaim event for %s, got %+v", host, events2)
	}
}

// --- ASG: EnsureScaleInProtection ---

func TestEnsureScaleInProtection_ProtectsUnprotectedInstances(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	client := newASGClientForTest(srv.URL())

	if _, err := client.CreateAutoScalingGroup(ctx, &autoscaling.CreateAutoScalingGroupInput{
		AutoScalingGroupName:             aws.String("workers"),
		MinSize:                          aws.Int32(0),
		MaxSize:                          aws.Int32(5),
		DesiredCapacity:                  aws.Int32(0),
		AvailabilityZones:                []string{"us-test-1a"},
		NewInstancesProtectedFromScaleIn: aws.Bool(true),
	}); err != nil {
		t.Fatalf("CreateAutoScalingGroup: %v", err)
	}
	srv.SetGroupInstanceType("workers", "c7g.large")
	if _, err := client.SetDesiredCapacity(ctx, &autoscaling.SetDesiredCapacityInput{
		AutoScalingGroupName: aws.String("workers"),
		DesiredCapacity:      aws.Int32(2),
	}); err != nil {
		t.Fatalf("SetDesiredCapacity: %v", err)
	}

	if err := p.EnsureScaleInProtection(ctx, "workers"); err != nil {
		t.Fatalf("EnsureScaleInProtection: %v", err)
	}

	out, err := client.DescribeAutoScalingGroups(ctx, &autoscaling.DescribeAutoScalingGroupsInput{
		AutoScalingGroupNames: []string{"workers"},
	})
	if err != nil {
		t.Fatalf("DescribeAutoScalingGroups: %v", err)
	}
	if len(out.AutoScalingGroups[0].Instances) != 2 {
		t.Fatalf("group instance count = %d, want 2", len(out.AutoScalingGroups[0].Instances))
	}
	for _, inst := range out.AutoScalingGroups[0].Instances {
		if !aws.ToBool(inst.ProtectedFromScaleIn) {
			t.Fatalf("instance %s not protected after EnsureScaleInProtection", aws.ToString(inst.InstanceId))
		}
	}
}

func TestEnsureScaleInProtection_ActionableErrorWhenGroupFlagOff(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	client := newASGClientForTest(srv.URL())

	if _, err := client.CreateAutoScalingGroup(ctx, &autoscaling.CreateAutoScalingGroupInput{
		AutoScalingGroupName: aws.String("web"),
		MinSize:              aws.Int32(0),
		MaxSize:              aws.Int32(5),
		DesiredCapacity:      aws.Int32(0),
		AvailabilityZones:    []string{"us-test-1a"},
		// NewInstancesProtectedFromScaleIn left unset (false).
	}); err != nil {
		t.Fatalf("CreateAutoScalingGroup: %v", err)
	}
	srv.SetGroupInstanceType("web", "c7g.large")

	err := p.EnsureScaleInProtection(ctx, "web")
	if err == nil {
		t.Fatal("expected an actionable error when NewInstancesProtectedFromScaleIn is false")
	}
}

// --- ASG: TerminateWithDecrement ---

func TestTerminateWithDecrement(t *testing.T) {
	srv, p := newHarness(t)
	ctx := testCtx(t)
	client := newASGClientForTest(srv.URL())

	if _, err := client.CreateAutoScalingGroup(ctx, &autoscaling.CreateAutoScalingGroupInput{
		AutoScalingGroupName: aws.String("wk"),
		MinSize:              aws.Int32(0),
		MaxSize:              aws.Int32(5),
		DesiredCapacity:      aws.Int32(0),
		AvailabilityZones:    []string{"us-test-1a"},
	}); err != nil {
		t.Fatalf("CreateAutoScalingGroup: %v", err)
	}
	srv.SetGroupInstanceType("wk", "c7g.large")
	if _, err := client.SetDesiredCapacity(ctx, &autoscaling.SetDesiredCapacityInput{
		AutoScalingGroupName: aws.String("wk"),
		DesiredCapacity:      aws.Int32(1),
	}); err != nil {
		t.Fatalf("SetDesiredCapacity: %v", err)
	}
	out, err := client.DescribeAutoScalingGroups(ctx, &autoscaling.DescribeAutoScalingGroupsInput{
		AutoScalingGroupNames: []string{"wk"},
	})
	if err != nil {
		t.Fatalf("DescribeAutoScalingGroups: %v", err)
	}
	if len(out.AutoScalingGroups[0].Instances) != 1 {
		t.Fatalf("setup: expected 1 instance, got %d", len(out.AutoScalingGroups[0].Instances))
	}
	host := core.HostID(aws.ToString(out.AutoScalingGroups[0].Instances[0].InstanceId))

	if err := p.TerminateWithDecrement(ctx, host, nil); err == nil {
		t.Fatal("expected TerminateWithDecrement with a nil receipt to be refused")
	}
	if got := srv.Terminated(); got != 0 {
		t.Fatalf("Terminated() = %d, want 0 after refusal", got)
	}

	r := newReceipt(t, host)
	if err := p.TerminateWithDecrement(ctx, host, r); err != nil {
		t.Fatalf("TerminateWithDecrement: %v", err)
	}
	if got := srv.Terminated(); got != 1 {
		t.Fatalf("Terminated() = %d, want 1", got)
	}

	out2, err := client.DescribeAutoScalingGroups(ctx, &autoscaling.DescribeAutoScalingGroupsInput{
		AutoScalingGroupNames: []string{"wk"},
	})
	if err != nil {
		t.Fatalf("DescribeAutoScalingGroups: %v", err)
	}
	if got := aws.ToInt32(out2.AutoScalingGroups[0].DesiredCapacity); got != 0 {
		t.Fatalf("DesiredCapacity after decrementing terminate = %d, want 0", got)
	}
}

// --- CancelOrder is a documented no-op ---

func TestCancelOrder_NoOp(t *testing.T) {
	_, p := newHarness(t)
	ctx := testCtx(t)
	if err := p.CancelOrder(ctx, testPool(core.LaneOnDemand), "any-order"); err != nil {
		t.Fatalf("CancelOrder: %v, want nil", err)
	}
}
