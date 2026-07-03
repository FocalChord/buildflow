package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/buildflow-dev/buildflow/internal/cell"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/obs"
)

// TraceEntry is one line of the E2E demand trace: an arrival plus the truth
// the platform knows and the autoscaler does not — the step's actual
// duration and outcome (the Wind Tunnel's SimWorkload, made external).
type TraceEntry struct {
	AtMS       int64     `json:"at_ms"`
	Step       core.Step `json:"step"`
	DurationMS int64     `json:"duration_ms"`
	Pass       bool      `json:"pass"`
}

// newWorldSimCmd bridges the E2E-B world (DR-0003): fake-AWS instances
// become kwok Nodes when they "boot"; Buildflow-managed pods run for their
// trace-true durations and complete; trace arrivals are POSTed to the
// brain's ingest — the platform and the physics, everything the autoscaler
// does not control.
func newWorldSimCmd() *cobra.Command {
	var (
		kubeconfig  string
		awsEndpoint string
		awsRegion   string
		tracePath   string
		ingestURL   string
		namespace   string
		joinDelay   time.Duration
		timeout     time.Duration
	)
	cmd := &cobra.Command{
		Use:   "worldsim",
		Short: "Simulate the world for the live-local E2E: nodes join, pods finish, steps arrive",
		RunE: func(cmd *cobra.Command, _ []string) error {
			log := obs.NewLogger()
			ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
			defer cancel()

			trace, err := readTrace(tracePath)
			if err != nil {
				return err
			}
			rc, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
			if err != nil {
				return fmt.Errorf("worldsim: kubeconfig: %w", err)
			}
			kube, err := kubernetes.NewForConfig(rc)
			if err != nil {
				return fmt.Errorf("worldsim: clientset: %w", err)
			}
			ec2c := ec2.NewFromConfig(awssdk.Config{
				Region:       awsRegion,
				Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
				BaseEndpoint: awssdk.String(awsEndpoint),
			})

			truth := make(map[core.StepID]TraceEntry, len(trace))
			for _, te := range trace {
				truth[te.Step.ID] = te
			}
			finished := make(chan core.StepID, len(trace))

			var wg sync.WaitGroup
			// (1) Arrivals: POST each step at its offset.
			wg.Add(1)
			go func() {
				defer wg.Done()
				start := time.Now()
				for _, te := range trace {
					wait := time.Duration(te.AtMS)*time.Millisecond - time.Since(start)
					if wait > 0 {
						select {
						case <-time.After(wait):
						case <-ctx.Done():
							return
						}
					}
					if err := postStep(ctx, ingestURL, te.Step); err != nil {
						log.Error("submit failed", "step", te.Step.ID, "err", err)
					}
				}
				log.Info("trace fully submitted", "steps", len(trace))
			}()
			// (2) Node bridge: fake-AWS instances ↔ kwok Nodes.
			wg.Add(1)
			go func() {
				defer wg.Done()
				bridgeNodes(ctx, log, ec2c, kube, joinDelay)
			}()
			// (3) Pod physics: complete running pods per trace truth.
			wg.Add(1)
			go func() {
				defer wg.Done()
				completePods(ctx, log, kube, namespace, truth, finished)
			}()

			// Wait until every trace step finished (or timeout).
			done := 0
			for done < len(trace) {
				select {
				case <-finished:
					done++
				case <-ctx.Done():
					return fmt.Errorf("worldsim: timed out with %d/%d steps finished", done, len(trace))
				}
			}
			log.Info("world complete: every trace step ran to completion", "steps", done)
			cancel()
			wg.Wait()
			return nil
		},
	}
	cmd.Flags().StringVar(&kubeconfig, "kubeconfig", "", "cell cluster kubeconfig")
	cmd.Flags().StringVar(&awsEndpoint, "aws-endpoint", "http://127.0.0.1:4566", "fake AWS endpoint")
	cmd.Flags().StringVar(&awsRegion, "aws-region", "us-test-1", "AWS region")
	cmd.Flags().StringVar(&tracePath, "trace", "trace.jsonl", "demand trace (JSONL of TraceEntry)")
	cmd.Flags().StringVar(&ingestURL, "ingest", "http://127.0.0.1:7070", "brain ingest base URL")
	cmd.Flags().StringVar(&namespace, "namespace", "buildflow", "pod namespace")
	cmd.Flags().DurationVar(&joinDelay, "join-delay", 500*time.Millisecond, "instance running → node created")
	cmd.Flags().DurationVar(&timeout, "timeout", 10*time.Minute, "give up after this long")
	return cmd
}

func readTrace(path string) ([]TraceEntry, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("worldsim: read trace: %w", err)
	}
	var out []TraceEntry
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var te TraceEntry
		if err := json.Unmarshal([]byte(line), &te); err != nil {
			return nil, fmt.Errorf("worldsim: trace line: %w", err)
		}
		out = append(out, te)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].AtMS < out[j].AtMS })
	if len(out) == 0 {
		return nil, fmt.Errorf("worldsim: trace %s is empty", path)
	}
	return out, nil
}

func postStep(ctx context.Context, base string, s core.Step) error {
	blob, err := json.Marshal(s)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/steps", bytes.NewReader(blob))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("ingest returned %s", resp.Status)
	}
	return nil
}

// bridgeNodes polls the fake provider and materializes running instances
// as kwok-managed Nodes carrying their pool labels — the "machine boots
// and its kubelet registers" physics.
func bridgeNodes(ctx context.Context, log interface {
	Info(string, ...any)
	Error(string, ...any)
}, ec2c *ec2.Client, kube kubernetes.Interface, joinDelay time.Duration) {
	noded := map[string]bool{}
	tick := time.NewTicker(300 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		out, err := ec2c.DescribeInstances(ctx, &ec2.DescribeInstancesInput{
			Filters: []ec2types.Filter{{Name: awssdk.String("tag:buildflow:managed"), Values: []string{"true"}}},
		})
		if err != nil {
			continue // transient; the fake may not be up yet
		}
		for _, res := range out.Reservations {
			for _, inst := range res.Instances {
				id := awssdk.ToString(inst.InstanceId)
				state := string(inst.State.Name)
				var poolTag string
				for _, tag := range inst.Tags {
					if awssdk.ToString(tag.Key) == "buildflow:pool" {
						poolTag = awssdk.ToString(tag.Value)
					}
				}
				switch {
				case state == "running" && !noded[id]:
					noded[id] = true
					pool, err := poolFromString(poolTag)
					if err != nil {
						log.Error("instance has bad pool tag", "id", id, "tag", poolTag, "err", err)
						continue
					}
					go func(id string, pool core.PoolKey) {
						select {
						case <-time.After(joinDelay):
						case <-ctx.Done():
							return
						}
						if err := createKwokNode(ctx, kube, id, pool); err != nil && !apierrors.IsAlreadyExists(err) {
							log.Error("create node", "id", id, "err", err)
						}
					}(id, pool)
				case (state == "terminated" || state == "stopped") && noded[id]:
					delete(noded, id)
					if err := kube.CoreV1().Nodes().Delete(ctx, id, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
						log.Error("delete node", "id", id, "err", err)
					}
				}
			}
		}
	}
}

// poolFromString parses "cell/4x/arm64/ondemand" (core.PoolKey.String()).
func poolFromString(s string) (core.PoolKey, error) {
	parts := strings.Split(s, "/")
	if len(parts) != 4 {
		return core.PoolKey{}, fmt.Errorf("want cell/tier/arch/lane, got %q", s)
	}
	var tier core.Tier
	switch parts[1] {
	case "1x":
		tier = core.Tier1x
	case "2x":
		tier = core.Tier2x
	case "4x":
		tier = core.Tier4x
	case "8x":
		tier = core.Tier8x
	default:
		return core.PoolKey{}, fmt.Errorf("bad tier %q", parts[1])
	}
	return core.PoolKey{
		Cell: core.CellID(parts[0]), Tier: tier,
		Arch: core.Arch(parts[2]), Lane: core.Lane(parts[3]),
	}, nil
}

func createKwokNode(ctx context.Context, kube kubernetes.Interface, name string, pool core.PoolKey) error {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      cell.PoolToLabels(pool),
			Annotations: map[string]string{"kwok.x-k8s.io/node": "fake"},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("16"),
				corev1.ResourceMemory: resource.MustParse("64Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("16"),
				corev1.ResourceMemory: resource.MustParse("64Gi"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
		},
	}
	_, err := kube.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
	return err
}

// completePods watches Buildflow-managed pods and finishes each one after
// its trace-true duration — run-to-completion physics on a real apiserver.
func completePods(ctx context.Context, log interface {
	Info(string, ...any)
	Error(string, ...any)
}, kube kubernetes.Interface, namespace string, truth map[core.StepID]TraceEntry, finished chan<- core.StepID) {
	scheduled := map[string]bool{}
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		pods, err := kube.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "buildflow.dev/managed=true",
		})
		if err != nil {
			continue
		}
		for i := range pods.Items {
			pod := pods.Items[i]
			if scheduled[pod.Name] || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
				continue
			}
			stepID := core.StepID(pod.Labels["buildflow.dev/step"])
			te, ok := truth[stepID]
			if !ok {
				continue
			}
			scheduled[pod.Name] = true
			go func(pod corev1.Pod, te TraceEntry) {
				select {
				case <-time.After(time.Duration(te.DurationMS) * time.Millisecond):
				case <-ctx.Done():
					return
				}
				phase := corev1.PodSucceeded
				if !te.Pass {
					phase = corev1.PodFailed
				}
				fresh, err := kube.CoreV1().Pods(namespace).Get(ctx, pod.Name, metav1.GetOptions{})
				if err != nil {
					return
				}
				fresh.Status.Phase = phase
				if _, err := kube.CoreV1().Pods(namespace).UpdateStatus(ctx, fresh, metav1.UpdateOptions{}); err != nil {
					log.Error("complete pod", "pod", pod.Name, "err", err)
					return
				}
				finished <- te.Step.ID
			}(pod, te)
		}
	}
}
