package shadow

import (
	"context"

	"github.com/FocalChord/buildflow/internal/contracts"
	"github.com/FocalChord/buildflow/internal/controller"
	"github.com/FocalChord/buildflow/internal/core"
	"github.com/FocalChord/buildflow/internal/orderbook"
)

// Cloud implements controller.CloudPort by recording intents and doing
// nothing (N5). Inventory truth flows exclusively from the cell plane's
// node observations, so the port emits no events; capacity orders never
// fill and expire at their deadlines — the resulting re-placed intents
// are the signal ("sustained want of N hosts"), bounded by the intent
// log's dedup.
type Cloud struct {
	intents *IntentLog
	// mutations counts calls that WOULD have mutated the provider; the
	// no-actions guarantee is asserted on this staying equal to the
	// intent count (i.e. nothing slipped past the decorator).
	mutations int
	// terminates counts would-be host kills (terminate + stop).
	terminates int
}

// NewCloud returns the shadow capacity port.
func NewCloud(intents *IntentLog) *Cloud { return &Cloud{intents: intents} }

// PlaceOrder implements controller.CloudPort: records the would-be ask.
func (c *Cloud) PlaceOrder(_ context.Context, o orderbook.Order) error {
	c.mutations++
	c.intents.Record(Intent{
		Action: "place-order", Pool: o.Pool.String(),
		Detail: map[string]any{
			"quantity": o.Quantity, "instance_type": o.Attempt.InstanceType,
			"zone": o.Attempt.Zone, "rung": o.Attempt.Rung, "order": string(o.ID),
		},
	})
	return nil
}

// CancelOrder implements controller.CloudPort.
func (c *Cloud) CancelOrder(_ context.Context, pool core.PoolKey, id core.OrderID) error {
	c.mutations++
	c.intents.Record(Intent{Action: "cancel-order", Pool: pool.String(), Detail: map[string]any{"order": string(id)}})
	return nil
}

// Terminate implements controller.CloudPort. The receipt is still spent —
// shadow mode exercises the full N2 path, it just stops short of the
// provider call.
func (c *Cloud) Terminate(_ context.Context, pool core.PoolKey, host core.HostID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.TerminateHost, host); err != nil {
		return err
	}
	c.mutations++
	c.terminates++
	c.intents.Record(Intent{Action: "terminate-host", Pool: pool.String(), Host: string(host)})
	return nil
}

// Stop implements controller.CloudPort (same guard boundary as Terminate).
func (c *Cloud) Stop(_ context.Context, pool core.PoolKey, host core.HostID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.TerminateHost, host); err != nil {
		return err
	}
	c.mutations++
	c.terminates++
	c.intents.Record(Intent{Action: "stop-host", Pool: pool.String(), Host: string(host)})
	return nil
}

// Start implements controller.CloudPort.
func (c *Cloud) Start(_ context.Context, pool core.PoolKey, host core.HostID) error {
	c.mutations++
	c.intents.Record(Intent{Action: "start-host", Pool: pool.String(), Host: string(host)})
	return nil
}

// Events implements controller.CloudPort: the shadow capacity plane is
// silent — hosts come from the cell plane's real node observations.
func (c *Cloud) Events(context.Context) ([]controller.CloudEvent, error) { return nil, nil }

// SuppressedMutations reports how many provider mutations were shadowed.
func (c *Cloud) SuppressedMutations() int { return c.mutations }

// TerminatesShadowed reports would-be host kills (terminate + stop).
func (c *Cloud) TerminatesShadowed() int { return c.terminates }
