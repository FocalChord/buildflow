package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/spf13/cobra"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/buildflow-dev/buildflow/internal/cell"
	"github.com/buildflow-dev/buildflow/internal/clock"
	"github.com/buildflow-dev/buildflow/internal/config"
	"github.com/buildflow-dev/buildflow/internal/contracts"
	"github.com/buildflow-dev/buildflow/internal/controller"
	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/obs"
	"github.com/buildflow-dev/buildflow/internal/provider/aws"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

// brainReport is the shutdown report artifact (goal E2E-B): the run
// summary plus the final order-book audit verdict.
type brainReport struct {
	Version     string            `json:"version"`
	GeneratedAt time.Time         `json:"generated_at"`
	Report      controller.Report `json:"report"`
	Audit       string            `json:"audit"` // "clean" or the violation
	Records     uint64            `json:"records"`
}

// newBrainCmd runs the control plane for real: real clock, real kube API
// via the in-process cell adapter, a cloud provider over HTTP (DR-0003).
func newBrainCmd() *cobra.Command {
	var (
		configPath   string
		cellSpecs    []string
		cloudKind    string
		awsEndpoint  string
		awsRegion    string
		recorderPath string
		ingestAddr   string
		opsAddr      string
		tick         time.Duration
		reportPath   string
	)
	cmd := &cobra.Command{
		Use:   "brain",
		Short: "Run the Buildflow control plane",
		RunE: func(cmd *cobra.Command, _ []string) error {
			log := obs.NewLogger()
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			cfg, err := config.Load(configPath)
			if err != nil {
				return err
			}

			// Flight recorder: replay what exists (recovery, I5), then append.
			var past []recorder.Record
			if raw, err := os.ReadFile(recorderPath); err == nil && len(raw) > 0 {
				past, err = recorder.NewReader(strings.NewReader(string(raw))).All()
				if err != nil {
					return fmt.Errorf("brain: replaying %s: %w", recorderPath, err)
				}
				log.Info("recovering from flight recorder", "records", len(past))
			}
			if err := os.MkdirAll(filepath.Dir(recorderPath), 0o755); err != nil {
				return fmt.Errorf("brain: recorder dir: %w", err)
			}
			f, err := os.OpenFile(recorderPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				return fmt.Errorf("brain: open recorder: %w", err)
			}
			defer func() { _ = f.Close() }()
			rec := recorder.NewStream(clock.System{}, f)

			// Cloud provider.
			if cloudKind != "aws" {
				return fmt.Errorf("brain: --cloud %q: only \"aws\" ships in v1 (docs/roadmap.md)", cloudKind)
			}
			awsCfg := aws.Config{Region: awsRegion, BaseEndpoint: awsEndpoint}
			if awsEndpoint != "" {
				// A fake endpoint needs no real identity (goal hard rule 5).
				awsCfg.Credentials = credentials.NewStaticCredentialsProvider("test", "test", "")
				awsCfg.Retryer = func() awssdk.Retryer { return awssdk.NopRetryer{} }
			}
			cloud, err := aws.New(ctx, awsCfg)
			if err != nil {
				return fmt.Errorf("brain: aws provider: %w", err)
			}

			brain := controller.New(clock.System{}, rec, cfg, cloud, controller.Options{Logger: log})

			// Cells: in-process adapters over each cell's kube API (DR-0003).
			for _, spec := range cellSpecs {
				name, kubeconfig, ok := strings.Cut(spec, "=")
				if !ok {
					return fmt.Errorf("brain: --cell wants name=kubeconfig, got %q", spec)
				}
				rc, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
				if err != nil {
					return fmt.Errorf("brain: kubeconfig for cell %s: %w", name, err)
				}
				ca, err := cell.NewFromRESTConfig(rc, cell.Config{CellID: core.CellID(name)}, log)
				if err != nil {
					return fmt.Errorf("brain: cell %s: %w", name, err)
				}
				if err := ca.Start(ctx); err != nil {
					return fmt.Errorf("brain: cell %s informers: %w", name, err)
				}
				defer ca.Close()
				brain.RegisterCell(core.CellID(name), ca)
			}

			// mu serializes the control loop against report/metrics reads:
			// the brain itself is single-loop by design (I6).
			var mu sync.Mutex
			var lastTick time.Time
			if err := brain.Recover(ctx, past); err != nil {
				return fmt.Errorf("brain: recovery: %w", err)
			}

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

			ingest := newIngestServer(ingestAddr, brain, &mu, log)
			go func() {
				if err := ingest.start(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Error("ingest server", "err", err)
				}
			}()

			log.Info("brain up", "pools", len(brain.PoolKeys()), "tick", tick,
				"ingest", ingestAddr, "ops", opsAddr, "recorder", recorderPath)

			ticker := time.NewTicker(tick)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					// Graceful freeze (N2): stop deciding, flush the ledger,
					// write the report. Nothing is drained or terminated on
					// the way out — a dead brain harms nothing.
					mu.Lock()
					rep := brainReport{
						Version:     "buildflow.report/v1",
						GeneratedAt: time.Now().UTC(),
						Report:      brain.Report(),
						Audit:       auditVerdict(brain),
						Records:     rec.Seq(),
					}
					mu.Unlock()
					if err := rec.Flush(); err != nil {
						log.Error("recorder flush", "err", err)
					}
					if reportPath != "" {
						blob, err := json.MarshalIndent(rep, "", "  ")
						if err != nil {
							return fmt.Errorf("brain: marshal report: %w", err)
						}
						if err := os.WriteFile(reportPath, blob, 0o644); err != nil {
							return fmt.Errorf("brain: write report: %w", err)
						}
						log.Info("report written; fleet frozen in place, builds safe", "path", reportPath)
					}
					return nil
				case <-ticker.C:
					start := time.Now()
					mu.Lock()
					err := brain.Tick(ctx)
					metrics.Refresh(brain)
					lastTick = time.Now()
					mu.Unlock()
					metrics.ObserveTick(time.Since(start))
					if err != nil {
						// An invariant breach means the process must not keep
						// actuating; freezing is the safe failure (N2).
						log.Error("tick failed; freezing", "err", err)
						_ = rec.Flush()
						return fmt.Errorf("brain: %w", err)
					}
					if err := rec.Flush(); err != nil {
						log.Error("recorder flush", "err", err)
						return fmt.Errorf("brain: recorder: %w", err)
					}
				}
			}
		},
	}
	cmd.Flags().StringVar(&configPath, "config", "buildflow.yaml", "operator config (two knobs per class, N8)")
	cmd.Flags().StringArrayVar(&cellSpecs, "cell", nil, "cell to serve, as name=kubeconfig (repeatable)")
	cmd.Flags().StringVar(&cloudKind, "cloud", "aws", "capacity provider")
	cmd.Flags().StringVar(&awsEndpoint, "aws-endpoint", "", "AWS endpoint override (fake server for E2E)")
	cmd.Flags().StringVar(&awsRegion, "aws-region", "us-test-1", "AWS region")
	cmd.Flags().StringVar(&recorderPath, "recorder", "flight.jsonl", "flight recorder path (append; replayed on start)")
	cmd.Flags().StringVar(&ingestAddr, "ingest", "127.0.0.1:7070", "step ingest listen address")
	cmd.Flags().StringVar(&opsAddr, "ops", "127.0.0.1:9090", "metrics/health listen address")
	cmd.Flags().DurationVar(&tick, "tick", 2*time.Second, "control loop interval")
	cmd.Flags().StringVar(&reportPath, "report", "", "write the run report here on shutdown")
	return cmd
}

func auditVerdict(b *controller.Brain) string {
	if err := b.Book().Audit(); err != nil {
		return err.Error()
	}
	return "clean"
}

// ingestServer is the platform-facing arrival API: POST /v1/steps
// acknowledges by durably recording (I5), GET /v1/report serves the live
// run summary.
type ingestServer struct {
	srv   *http.Server
	brain *controller.Brain
	mu    *sync.Mutex
}

func newIngestServer(addr string, brain *controller.Brain, mu *sync.Mutex, log interface{ Warn(string, ...any) }) *ingestServer {
	s := &ingestServer{brain: brain, mu: mu}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/steps", func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			core.Step
			Contract *core.Contract `json:"contract"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "bad step json: "+err.Error(), http.StatusBadRequest)
			return
		}
		step := payload.Step
		if payload.Contract != nil {
			step.Contract = *payload.Contract
		} else {
			// No explicit contract: infer from semantics (§4.4).
			step.Contract = contracts.Infer(contracts.StepMeta{Name: step.Name})
		}
		if step.ID == "" || !step.Tier.Valid() {
			http.Error(w, "step needs id and a valid tier (1|2|4|8)", http.StatusBadRequest)
			return
		}
		if step.EnqueuedAt.IsZero() {
			step.EnqueuedAt = time.Now().UTC()
		}
		if err := s.brain.Submit(step); err != nil {
			if errors.Is(err, controller.ErrBackpressure) {
				http.Error(w, err.Error(), http.StatusTooManyRequests)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("GET /v1/report", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		rep := brainReport{
			Version:     "buildflow.report/v1",
			GeneratedAt: time.Now().UTC(),
			Report:      s.brain.Report(),
			Audit:       auditVerdict(s.brain),
		}
		open := s.brain.OpenSteps()
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			brainReport
			OpenSteps int `json:"open_steps"`
		}{rep, open})
	})
	s.srv = &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	_ = log
	return s
}

func (s *ingestServer) start(ctx context.Context) error {
	errc := make(chan error, 1)
	go func() { errc <- s.srv.ListenAndServe() }()
	select {
	case <-ctx.Done():
		shCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return s.srv.Shutdown(shCtx)
	case err := <-errc:
		return err
	}
}
