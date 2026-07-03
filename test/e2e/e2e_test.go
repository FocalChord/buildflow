//go:build e2e_local

// Package e2e is the live-local system test (goal E2E-B): the real
// buildflow binaries run as separate OS processes — brain, fake AWS,
// world simulator — against a real Kubernetes API server managed by kwok
// (no Docker, genuine client-go paths). A recorded demand trace replays
// through ingest; the run must produce a report artifact showing per-class
// p95 time-to-start, the cost proxy, zero PROTECTED terminations, and a
// clean order-book audit.
package e2e

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/buildflow-dev/buildflow/internal/core"
	"github.com/buildflow-dev/buildflow/internal/recorder"
)

const (
	clusterName = "buildflow-e2e"
	fakeAWSAddr = "127.0.0.1:4567"
	ingestAddr  = "127.0.0.1:7071"
	opsAddr     = "127.0.0.1:9091"
	traceSteps  = 60
)

type traceEntry struct {
	AtMS       int64     `json:"at_ms"`
	Step       core.Step `json:"step"`
	DurationMS int64     `json:"duration_ms"`
	Pass       bool      `json:"pass"`
}

func TestLiveLocalE2E(t *testing.T) {
	repo := repoRoot(t)
	artifacts := filepath.Join(repo, "artifacts")
	if err := os.MkdirAll(artifacts, 0o755); err != nil {
		t.Fatal(err)
	}
	bin := buildBinary(t, repo)

	// --- kwok cluster: a real kube-apiserver, simulated kubelets ---
	kubeconfig := createCluster(t)

	// --- process 1: fake AWS ---
	fakeaws := startProcess(t, bin, "fakeaws", "--addr", fakeAWSAddr, "--boot-latency", "1s")
	waitHTTP(t, "http://"+fakeAWSAddr, 30*time.Second) // any response means listening

	// --- config + trace ---
	cfgPath := filepath.Join(t.TempDir(), "buildflow.yaml")
	writeFile(t, cfgPath, e2eConfig)
	tracePath := filepath.Join(t.TempDir(), "trace.jsonl")
	trace := writeTrace(t, tracePath)

	recorderPath := filepath.Join(artifacts, "e2e-flight.jsonl")
	reportPath := filepath.Join(artifacts, "e2e-report.json")
	_ = os.Remove(recorderPath)
	_ = os.Remove(reportPath)

	// --- process 2: the brain ---
	brain := startProcess(t, bin, "brain",
		"--config", cfgPath,
		"--cell", "cell-a="+kubeconfig,
		"--cloud", "aws",
		"--aws-endpoint", "http://"+fakeAWSAddr,
		"--recorder", recorderPath,
		"--ingest", ingestAddr,
		"--ops", opsAddr,
		"--tick", "1s",
		"--report", reportPath,
	)
	waitHTTP(t, "http://"+opsAddr+"/healthz", 30*time.Second)

	// --- process 3: the world ---
	worldsim := startProcess(t, bin, "worldsim",
		"--kubeconfig", kubeconfig,
		"--aws-endpoint", "http://"+fakeAWSAddr,
		"--trace", tracePath,
		"--ingest", "http://"+ingestAddr,
		"--timeout", "8m",
	)

	// The world simulator exits zero once every trace step ran to
	// completion on the real apiserver.
	if err := worldsim.Wait(); err != nil {
		t.Fatalf("worldsim: %v", err)
	}

	// Let the brain observe the last completions, then ask it to settle.
	deadline := time.Now().Add(90 * time.Second)
	for {
		var live struct {
			OpenSteps int `json:"open_steps"`
			Audit     string
		}
		getJSON(t, "http://"+ingestAddr+"/v1/report", &live)
		if live.OpenSteps == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("brain still tracks %d steps after the world completed", live.OpenSteps)
		}
		time.Sleep(time.Second)
	}

	// Graceful freeze: SIGTERM writes the report artifact (N2).
	if err := brain.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := brain.Wait(); err != nil {
		t.Fatalf("brain exit: %v", err)
	}
	_ = fakeaws.Process.Signal(syscall.SIGTERM)
	_, _ = fakeaws.Process.Wait()

	// --- the report artifact (goal E2E-B) ---
	var report struct {
		Version string `json:"version"`
		Report  struct {
			P95TimeToStart map[string]int64   `json:"p95_time_to_start"`
			Samples        map[string]int     `json:"samples"`
			HostHours      map[string]float64 `json:"host_hours"`
			TotalHostHours float64            `json:"total_host_hours"`
			PendingSteps   int                `json:"pending_steps"`
		} `json:"report"`
		Audit   string `json:"audit"`
		Records uint64 `json:"records"`
	}
	raw, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("report artifact missing: %v", err)
	}
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatalf("report artifact unparsable: %v", err)
	}
	t.Logf("report: %s", raw)

	// Order-book audit clean.
	if report.Audit != "clean" {
		t.Errorf("order-book audit: %s", report.Audit)
	}
	// p95 time-to-start per class within the E2E envelope. Physics here:
	// 1s fake boot + ~0.5s join + 1s ticks; 30s is a generous-but-real
	// bound for interactive.
	p95Interactive := time.Duration(report.Report.P95TimeToStart["interactive"])
	if p95Interactive <= 0 || p95Interactive > 30*time.Second {
		t.Errorf("interactive p95 = %s, want (0, 30s]", p95Interactive)
	}
	// Every step started; cost proxy accrued.
	started := 0
	for _, n := range report.Report.Samples {
		started += n
	}
	if started < traceSteps {
		t.Errorf("only %d/%d steps started", started, traceSteps)
	}
	if report.Report.TotalHostHours <= 0 {
		t.Error("cost proxy did not accrue")
	}
	if report.Report.PendingSteps != 0 {
		t.Errorf("%d steps still pending", report.Report.PendingSteps)
	}

	// --- the flight ledger: zero PROTECTED terminations, no breaches ---
	fr, err := os.Open(recorderPath)
	if err != nil {
		t.Fatal(err)
	}
	defer fr.Close()
	records, err := recorder.NewReader(fr).All()
	if err != nil {
		t.Fatal(err)
	}
	protected := map[string]bool{}
	for _, te := range trace {
		if te.Step.Contract == core.PROTECTED {
			protected[string(te.Step.ID)] = true
		}
	}
	finishedProtected := map[string]bool{}
	for _, r := range records {
		switch r.Kind {
		case recorder.KindInvariantBreach:
			t.Errorf("invariant breach in ledger: %s", r.Payload)
		case recorder.KindStepState:
			var p struct {
				Step  string `json:"step"`
				State string `json:"state"`
				Note  string `json:"note"`
			}
			if err := json.Unmarshal(r.Payload, &p); err != nil {
				continue
			}
			if protected[p.Step] {
				switch p.State {
				case "lost", "failed":
					t.Errorf("PROTECTED step %s ended %q (%s) — zero PROTECTED terminations required (I1)", p.Step, p.State, p.Note)
				case "finished":
					finishedProtected[p.Step] = true
				}
			}
		}
	}
	if len(finishedProtected) != len(protected) {
		t.Errorf("only %d/%d PROTECTED steps finished", len(finishedProtected), len(protected))
	}
	if len(records) == 0 {
		t.Error("flight ledger is empty")
	}
	t.Logf("E2E-B green: %d steps, p95 interactive %s, %.2f host-hours, %d ledger records, report at %s",
		started, p95Interactive, report.Report.TotalHostHours, len(records), reportPath)
}

const e2eConfig = `
version: 1
cells: [{name: cell-a, weight: 1}]
classes:
  interactive: {slo_p95_time_to_start: "30s", posture: aggressive}
  scheduled:   {slo_p95_time_to_start: "5m",  posture: balanced}
pools:
  - tier: 1
    arch: arm64
    lane: ondemand
    slots_per_host: 4
    fallback:
      - {instance_type: m7g.xlarge, zone: az-a}
      - {instance_type: m7g.xlarge, zone: az-b}
tenancy: {burst_credits: 500, refill_per_minute: 200}
`

// writeTrace generates the recorded demand trace: 60 steps over ~45s,
// tiers 1x, mostly RESTARTABLE with PROTECTED deploys mixed in, true
// durations 3–9s.
func writeTrace(t *testing.T, path string) []traceEntry {
	t.Helper()
	rng := rand.New(rand.NewPCG(7, 11))
	var sb strings.Builder
	entries := make([]traceEntry, 0, traceSteps)
	for i := range traceSteps {
		contract := core.RESTARTABLE
		name := "unit tests"
		if i%10 == 0 {
			contract = core.PROTECTED
			name = "deploy to prod"
		}
		te := traceEntry{
			AtMS: int64(i) * 750,
			Step: core.Step{
				ID:       core.StepID(fmt.Sprintf("step-%04d", i)),
				Tenant:   "tenant-a",
				Repo:     fmt.Sprintf("repo-%02d", i%6),
				Name:     name,
				Tier:     core.Tier1x,
				Arch:     core.ArchARM64,
				Class:    core.ClassInteractive,
				Contract: contract,
				Timeout:  2 * time.Hour,
			},
			DurationMS: 3000 + rng.Int64N(6000),
			Pass:       true,
		}
		entries = append(entries, te)
		blob, err := json.Marshal(te)
		if err != nil {
			t.Fatal(err)
		}
		sb.Write(blob)
		sb.WriteByte('\n')
	}
	writeFile(t, path, sb.String())
	return entries
}

func repoRoot(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		t.Fatalf("repo root: %v", err)
	}
	return strings.TrimSpace(string(out))
}

func buildBinary(t *testing.T, repo string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "buildflow")
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/buildflow")
	cmd.Dir = repo
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func createCluster(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("kwokctl"); err != nil {
		t.Fatalf("kwokctl not on PATH — install kwok (brew install kwok): %v", err)
	}
	_ = exec.Command("kwokctl", "delete", "cluster", "--name", clusterName).Run()
	create := exec.Command("kwokctl", "create", "cluster", "--name", clusterName, "--runtime", "binary", "--wait", "5m")
	if out, err := create.CombinedOutput(); err != nil {
		t.Fatalf("kwokctl create: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		_ = exec.Command("kwokctl", "delete", "cluster", "--name", clusterName).Run()
	})
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig := filepath.Join(home, ".kwok", "clusters", clusterName, "kubeconfig.yaml")
	if _, err := os.Stat(kubeconfig); err != nil {
		t.Fatalf("kubeconfig missing at %s: %v", kubeconfig, err)
	}
	// The brain's cell adapter needs the namespace to exist.
	kubectl := exec.Command("kwokctl", "--name", clusterName, "kubectl", "create", "namespace", "buildflow")
	if out, err := kubectl.CombinedOutput(); err != nil && !strings.Contains(string(out), "already exists") {
		t.Fatalf("create namespace: %v\n%s", err, out)
	}
	return kubeconfig
}

func startProcess(t *testing.T, bin string, args ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(bin, args...)
	log, err := os.Create(filepath.Join(t.TempDir(), args[0]+".log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout = log
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", args[0], err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
		_ = log.Close()
		if t.Failed() {
			if raw, err := os.ReadFile(log.Name()); err == nil {
				t.Logf("--- %s log ---\n%s", args[0], tail(string(raw), 4000))
			}
		}
	})
	return cmd
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "…" + s[len(s)-n:]
}

func waitHTTP(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("%s not reachable within %s", url, timeout)
}

func getJSON(t *testing.T, url string, v any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
