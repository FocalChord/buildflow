// Package obs is the operational surface of a live brain: Prometheus
// metrics, health and readiness endpoints, structured logging setup. The
// metrics here are the ones the runbook says matter — SLO attainment,
// inventory position truth, guard denials — not a firehose (N1: utilization
// is diagnostic, never a target).
package obs

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/buildflow-dev/buildflow/internal/controller"
)

// NewLogger builds the process logger: JSON to stderr, level from
// BUILDFLOW_LOG_LEVEL (debug|info|warn|error, default info).
func NewLogger() *slog.Logger {
	level := slog.LevelInfo
	switch os.Getenv("BUILDFLOW_LOG_LEVEL") {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}

// Metrics owns the brain's Prometheus instruments, refreshed once per tick.
type Metrics struct {
	registry *prometheus.Registry

	pending     *prometheus.GaugeVec
	running     *prometheus.GaugeVec
	outstanding *prometheus.GaugeVec
	target      *prometheus.GaugeVec
	p95         *prometheus.GaugeVec
	hostHours   prometheus.Gauge
	openSteps   prometheus.Gauge
	tickSecs    prometheus.Histogram
}

// NewMetrics registers the instrument set on a fresh registry.
func NewMetrics() *Metrics {
	m := &Metrics{registry: prometheus.NewRegistry()}
	m.pending = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "buildflow_pending_steps", Help: "Steps queued per pool; sustained growth means the SLO is burning (N1).",
	}, []string{"pool"})
	m.running = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "buildflow_hosts_running", Help: "Hosts credited to the order book per pool (I2 truth).",
	}, []string{"pool"})
	m.outstanding = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "buildflow_orders_outstanding", Help: "Live capacity ask per pool; never exceeds target-running (I2).",
	}, []string{"pool"})
	m.target = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "buildflow_hosts_target", Help: "Newsvendor warm target per pool (F3).",
	}, []string{"pool"})
	m.p95 = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "buildflow_time_to_start_p95_seconds", Help: "Per-class p95 time-to-start — THE service objective (N1).",
	}, []string{"class"})
	m.hostHours = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "buildflow_host_hours_total", Help: "Accumulated cost proxy in host-hours.",
	})
	m.openSteps = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "buildflow_open_steps", Help: "Steps tracked (queued or running); leaks show here (soak_week).",
	})
	m.tickSecs = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "buildflow_tick_duration_seconds", Help: "Control-loop tick latency (scale_stress bound).",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 12),
	})
	m.registry.MustRegister(m.pending, m.running, m.outstanding, m.target, m.p95, m.hostHours, m.openSteps, m.tickSecs)
	return m
}

// ObserveTick records one control-loop iteration's wall latency.
func (m *Metrics) ObserveTick(d time.Duration) { m.tickSecs.Observe(d.Seconds()) }

// Refresh re-reads the brain's public state into the gauges.
func (m *Metrics) Refresh(b *controller.Brain) {
	for _, k := range b.PoolKeys() {
		pool := k.String()
		m.pending.WithLabelValues(pool).Set(float64(b.Placer().Pending(k)))
		m.running.WithLabelValues(pool).Set(float64(b.Book().Running(k)))
		m.outstanding.WithLabelValues(pool).Set(float64(b.Book().Outstanding(k)))
		m.target.WithLabelValues(pool).Set(float64(b.Book().Target(k)))
	}
	rep := b.Report()
	for class, d := range rep.P95TimeToStart {
		m.p95.WithLabelValues(string(class)).Set(d.Seconds())
	}
	m.hostHours.Set(rep.TotalHostHours)
	m.openSteps.Set(float64(b.OpenSteps()))
}

// Server serves /metrics, /healthz and /readyz. Health means the process
// is alive; readiness means the brain has completed at least one tick
// recently. A dead brain freezes the fleet and harms nothing (N2) — the
// endpoints exist so operators notice, not to trigger anything violent.
type Server struct {
	srv        *http.Server
	metrics    *Metrics
	lastTick   func() time.Time
	staleAfter time.Duration
}

// NewServer builds the ops HTTP server on addr. lastTick reports the most
// recent completed control tick for readiness.
func NewServer(addr string, m *Metrics, lastTick func() time.Time) *Server {
	s := &Server{metrics: m, lastTick: lastTick, staleAfter: 2 * time.Minute}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		last := s.lastTick()
		if last.IsZero() || time.Since(last) > s.staleAfter {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, "brain stale: last tick %v\nfleet is frozen in place; builds are safe (N2)\n", last)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})
	s.srv = &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	return s
}

// Start serves until ctx is done, then shuts down gracefully.
func (s *Server) Start(ctx context.Context) error {
	errc := make(chan error, 1)
	go func() { errc <- s.srv.ListenAndServe() }()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return s.srv.Shutdown(shutdownCtx)
	case err := <-errc:
		return fmt.Errorf("obs: serve %s: %w", s.srv.Addr, err)
	}
}
