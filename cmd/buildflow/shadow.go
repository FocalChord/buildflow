package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/FocalChord/buildflow/internal/clock"
	"github.com/FocalChord/buildflow/internal/config"
	"github.com/FocalChord/buildflow/internal/controller"
	"github.com/FocalChord/buildflow/internal/core"
	"github.com/FocalChord/buildflow/internal/obs"
	"github.com/FocalChord/buildflow/internal/recorder"
	"github.com/FocalChord/buildflow/internal/shadow"
)

// newShadowCmd is shadow mode (N5): the promotion-ladder rung between the
// Wind Tunnel and a canary cell. The full brain runs against the live
// cluster and live demand; every actuation is recorded as an intent and
// executed by nobody.
func newShadowCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "shadow",
		Short: "Run the brain against production traffic without acting (N5)",
	}
	root.AddCommand(newShadowRunCmd())
	root.AddCommand(newShadowAnalyzeCmd())
	return root
}

func newShadowRunCmd() *cobra.Command {
	var (
		configPath   string
		kubeconfig   string
		recorderPath string
		opsAddr      string
		tick         time.Duration
		duration     time.Duration
	)
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Observe, decide, record — act on nothing",
		RunE: func(cmd *cobra.Command, _ []string) error {
			log := obs.NewLogger()
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			cfg, err := config.Load(configPath)
			if err != nil {
				return err
			}
			if cfg.Shadow == nil {
				return fmt.Errorf("shadow: %s has no `shadow:` section — add namespaces and node_groups (see docs/runbook.md)", configPath)
			}
			if len(cfg.Cells) != 1 {
				return fmt.Errorf("shadow: exactly one cell per shadowed cluster (got %d)", len(cfg.Cells))
			}
			cellID := cfg.Cells[0].Name

			if err := os.MkdirAll(filepath.Dir(recorderPath), 0o755); err != nil {
				return fmt.Errorf("shadow: recorder dir: %w", err)
			}
			f, err := os.OpenFile(recorderPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				return fmt.Errorf("shadow: open recorder: %w", err)
			}
			defer func() { _ = f.Close() }()
			rec := recorder.NewStream(clock.System{}, f)
			rec.Record(recorder.KindRunMeta, map[string]any{
				"mode": "shadow", "namespaces": cfg.Shadow.Namespaces, "cell": cellID,
			})

			rc, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
			if err != nil {
				return fmt.Errorf("shadow: kubeconfig: %w", err)
			}
			kube, err := kubernetes.NewForConfig(rc)
			if err != nil {
				return fmt.Errorf("shadow: clientset: %w", err)
			}

			intents := shadow.NewIntentLog(clock.System{}, rec)
			cloud := shadow.NewCloud(intents)
			brain := controller.New(clock.System{}, rec, cfg, cloud, controller.Options{Logger: log})

			slots := map[core.PoolKey]int{}
			for _, ps := range cfg.Pools {
				slots[ps.Key(cellID)] = ps.SlotsPerHost
			}
			cell, err := shadow.NewCell(kube, cellID, *cfg.Shadow, slots, rec, intents, log)
			if err != nil {
				return err
			}
			cell.OnStepArrival = func(s core.Step) {
				if err := brain.Submit(s); err != nil {
					log.Warn("shadow submit shed", "step", s.ID, "err", err)
				}
			}
			if err := cell.Start(ctx); err != nil {
				return err
			}
			defer cell.Close()
			brain.RegisterCell(cellID, cell)

			var mu sync.Mutex
			var lastTick time.Time
			metrics := obs.NewMetrics()
			ops := obs.NewServer(opsAddr, metrics, func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return lastTick
			})
			go func() {
				if err := ops.Start(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Error("ops server", "err", err)
				}
			}()

			log.Info("shadow up: observing, deciding, acting on NOTHING",
				"namespaces", cfg.Shadow.Namespaces, "node_groups", len(cfg.Shadow.NodeGroups),
				"recorder", recorderPath, "tick", tick)

			var deadline <-chan time.Time
			if duration > 0 {
				t := time.NewTimer(duration)
				defer t.Stop()
				deadline = t.C
			}
			ticker := time.NewTicker(tick)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
				case <-deadline:
					log.Info("shadow window complete")
				case <-ticker.C:
					start := time.Now()
					mu.Lock()
					err := brain.Tick(ctx)
					metrics.Refresh(brain)
					lastTick = time.Now()
					mu.Unlock()
					metrics.ObserveTick(time.Since(start))
					if err != nil {
						log.Error("tick failed", "err", err)
						_ = rec.Flush()
						return fmt.Errorf("shadow: %w", err)
					}
					if err := rec.Flush(); err != nil {
						return fmt.Errorf("shadow: recorder: %w", err)
					}
					continue
				}
				// Shutdown: flush and print the analysis of this run.
				if err := rec.Flush(); err != nil {
					log.Error("recorder flush", "err", err)
				}
				log.Info("shadow done; zero actions taken",
					"suppressed_cloud", cloud.SuppressedMutations(),
					"suppressed_kube", cell.SuppressedMutations())
				return analyzeFile(cmd, recorderPath, "")
			}
		},
	}
	cmd.Flags().StringVar(&configPath, "config", "buildflow.yaml", "operator config with a shadow: section")
	cmd.Flags().StringVar(&kubeconfig, "kubeconfig", "", "cluster to shadow (empty = in-cluster ServiceAccount)")
	cmd.Flags().StringVar(&recorderPath, "recorder", "shadow-flight.jsonl", "flight recorder path")
	cmd.Flags().StringVar(&opsAddr, "ops", "127.0.0.1:9092", "metrics/health listen address")
	cmd.Flags().DurationVar(&tick, "tick", 15*time.Second, "control loop interval")
	cmd.Flags().DurationVar(&duration, "duration", 0, "stop after this long (0 = until signal)")
	return cmd
}

func newShadowAnalyzeCmd() *cobra.Command {
	var (
		recorderPath string
		jsonPath     string
	)
	cmd := &cobra.Command{
		Use:   "analyze",
		Short: "Compare would-be Buildflow actions with the incumbent's actual behavior",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return analyzeFile(cmd, recorderPath, jsonPath)
		},
	}
	cmd.Flags().StringVar(&recorderPath, "recorder", "shadow-flight.jsonl", "shadow run's flight recorder")
	cmd.Flags().StringVar(&jsonPath, "json", "", "also write the analysis as JSON to this path")
	return cmd
}

func analyzeFile(cmd *cobra.Command, recorderPath, jsonPath string) error {
	f, err := os.Open(recorderPath)
	if err != nil {
		return fmt.Errorf("shadow analyze: %w", err)
	}
	defer func() { _ = f.Close() }()
	a, err := shadow.Analyze(f)
	if err != nil {
		return err
	}
	a.Render(cmd.OutOrStdout())
	if jsonPath != "" {
		blob, err := json.MarshalIndent(a, "", "  ")
		if err != nil {
			return fmt.Errorf("shadow analyze: marshal: %w", err)
		}
		if err := os.WriteFile(jsonPath, blob, 0o644); err != nil {
			return fmt.Errorf("shadow analyze: write %s: %w", jsonPath, err)
		}
	}
	return nil
}
