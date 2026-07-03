package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/buildflow-dev/buildflow/internal/obs"
	"github.com/buildflow-dev/buildflow/internal/provider/fakeaws"
)

// newFakeAWSCmd serves the fake EC2/ASG API as its own process — the
// capacity plane of the live-local E2E (DR-0003; goal hard rule 5: no real
// cloud credentials on any default path).
func newFakeAWSCmd() *cobra.Command {
	var (
		addr        string
		bootLatency time.Duration
	)
	cmd := &cobra.Command{
		Use:   "fakeaws",
		Short: "Serve a fake AWS EC2/Auto Scaling API with scriptable faults",
		RunE: func(cmd *cobra.Command, _ []string) error {
			log := obs.NewLogger()
			srv := fakeaws.New()
			srv.SetBootLatency(bootLatency)

			ln, err := net.Listen("tcp", addr)
			if err != nil {
				return fmt.Errorf("fakeaws: listen %s: %w", addr, err)
			}
			hs := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			log.Info("fakeaws serving", "addr", ln.Addr().String(), "boot_latency", bootLatency)
			errc := make(chan error, 1)
			go func() { errc <- hs.Serve(ln) }()
			select {
			case <-ctx.Done():
				shCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				return hs.Shutdown(shCtx)
			case err := <-errc:
				return fmt.Errorf("fakeaws: serve: %w", err)
			}
		},
	}
	cmd.Flags().StringVar(&addr, "addr", "127.0.0.1:4566", "listen address")
	cmd.Flags().DurationVar(&bootLatency, "boot-latency", 2*time.Second, "instance pending→running latency")
	return cmd
}
