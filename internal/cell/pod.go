package cell

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/buildflow-dev/buildflow/internal/core"
)

// stepImage is the container image every step pod runs. It is never
// actually pulled against kwok (kwok fakes the kubelet entirely) and is a
// placeholder against a real cluster until the sandbox fabric (feature 3)
// picks a real step-runner image.
const stepImage = "buildflow/step:v1"

// stepContainerName names the (only) container in every step pod.
const stepContainerName = "step"

// podName renders a core.StepID as the pod name it is created under. Step
// IDs are already DNS-1123-safe ("step-0000001"); lower-casing is
// defense in depth against a caller that hands in mixed case.
func podName(id core.StepID) string { return strings.ToLower(string(id)) }

// StartStep implements controller.CellPort: it creates a pod pinned to host
// via Spec.NodeName, never touching kube-scheduler (F4: Buildflow is its
// own scheduler; placement and scaling are one decision, made once, here).
// StartStep errors if a pod for this step already exists — StartStep is not
// idempotent-retry-safe by design, matching internal/sim/simcell.StartStep's
// duplicate-claim error.
func (c *Cell) StartStep(ctx context.Context, pool core.PoolKey, host core.HostID, s core.Step) error {
	stepJSON, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("cell: marshal step %s: %w", s.ID, err)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName(s.ID),
			Namespace: c.namespace,
			Labels: map[string]string{
				LabelManaged:  "true",
				LabelStep:     string(s.ID),
				LabelTenant:   string(s.Tenant),
				LabelClass:    string(s.Class),
				LabelContract: contractLabel(s.Contract),
			},
			Annotations: map[string]string{
				AnnotationStepJSON: string(stepJSON),
			},
		},
		Spec: corev1.PodSpec{
			// Buildflow placed this step on host already (F4); NodeName
			// pins it directly and no kube-scheduler decision ever runs.
			NodeName:      string(host),
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{
				{
					Name:      stepContainerName,
					Image:     stepImage,
					Resources: resourceRequirements(s.Requests),
				},
			},
			// No tolerations: pods are placed before any draining taint is
			// applied, and the draining taint's NoSchedule effect does not
			// evict what is already running — Escalator's taint-and-wait,
			// kept verbatim (see TaintDraining's doc comment).
		},
	}

	if _, err := c.clientset.CoreV1().Pods(c.namespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("cell: step %s already running on %s: %w", s.ID, host, err)
		}
		return fmt.Errorf("cell: create pod for step %s on %s: %w", s.ID, host, err)
	}
	c.log.Info("cell: step started", "step", s.ID, "pool", pool, "host", host)
	return nil
}

// resourceRequirements renders a core.Resources into a Kubernetes
// ResourceRequirements, mapping the two dimensions Kubernetes natively
// models (MilliCPU -> cpu, MemoryMiB -> memory) into both Requests and
// Limits, so every step pod is Guaranteed QoS at the size it declared. IOPS,
// throughput and ephemeral disk (F6's other dimensions) have no Kubernetes
// resource-model analog and are intentionally not mapped here — a leak this
// package's godoc names rather than hides. A zero-value core.Resources
// (both fields zero) yields an empty ResourceRequirements.
func resourceRequirements(r core.Resources) corev1.ResourceRequirements {
	if r.MilliCPU == 0 && r.MemoryMiB == 0 {
		return corev1.ResourceRequirements{}
	}
	list := corev1.ResourceList{}
	if r.MilliCPU != 0 {
		list[corev1.ResourceCPU] = *resource.NewMilliQuantity(r.MilliCPU, resource.DecimalSI)
	}
	if r.MemoryMiB != 0 {
		list[corev1.ResourceMemory] = *resource.NewQuantity(r.MemoryMiB*1024*1024, resource.BinarySI)
	}
	return corev1.ResourceRequirements{Requests: list, Limits: list.DeepCopy()}
}
