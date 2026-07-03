package cell

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/core"
)

// Preempt implements controller.CellPort: the sandbox-kill boundary. It
// calls contracts.Spend immediately before the destructive delete and
// refuses — without making any apiserver call — if the receipt does not
// cover PreemptStep on host (N2: this is the single choke point where a
// pod can be destructively removed by this package).
func (c *Cell) Preempt(ctx context.Context, pool core.PoolKey, host core.HostID, step core.StepID, r *contracts.Receipt) error {
	if err := contracts.Spend(r, contracts.PreemptStep, host); err != nil {
		return fmt.Errorf("cell: preempt %s on %s: %w", step, host, err)
	}
	// Preempt already got its authorization from the N2 guard, so there is
	// no reason to wait out a normal pod termination grace period once the
	// delete is sanctioned: grace period zero deletes immediately.
	err := c.clientset.CoreV1().Pods(c.namespace).Delete(ctx, podName(step), metav1.DeleteOptions{
		GracePeriodSeconds: ptrInt64(0),
	})
	if err != nil {
		return fmt.Errorf("cell: delete pod for step %s on %s: %w", step, host, err)
	}
	c.log.Info("cell: step preempted", "step", step, "pool", pool, "host", host)
	return nil
}

func ptrInt64(v int64) *int64 { return &v }
