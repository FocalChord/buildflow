# PROGRESS — Buildflow v1.0.0

Working plan for implementing `design-doc.md` per `goal.md`. Kept current at every
milestone boundary. Each milestone has an **executable gate**; a milestone is done only
when its gate output is pasted under it.

## Milestones

- [x] **M0 — Bootstrap.** Repo layout, Apache-2.0, module, Makefile, lint config, CI
      workflow, decision records, subagents.
      Gate: `make check` (fmt+vet+lint on empty skeleton) green; first commit.
- [x] **M1 — Deterministic kernel.** `Clock` port (real + virtual), discrete-event
      engine, seeded RNG streams, FlightRecorder with versioned schema.
      Gate: `go test -race ./internal/{clock,sim/engine,recorder}/...` incl. determinism
      double-run hash test.
- [x] **M2 — Contracts & N2 guard.** PROTECTED/RESTARTABLE/CHECKPOINTABLE, central
      termination guard with unforgeable tickets; CHECKPOINTABLE→RESTARTABLE degradation.
      Gate: `go test -race ./internal/contracts/...` incl. guard-bypass proof tests.
- [x] **M3 — Order book.** Truthful capacity ledger: desired ≡ running + Σ live orders;
      idempotent orders; cancel shrinks ask; anti-windup (ICE incident machinery).
      Gate: `go test -race ./internal/orderbook/...` incl. property tests (rapid).
- [x] **M4 — Demand & prediction.** DemandLedger (4 horizons), Forecaster (seasonal +
      cron + DAG lookahead + leading indicators), DurationOracle (empirical percentiles,
      error injection port).
      Gate: `go test -race ./internal/{ledger,oracle}/...`.
- [x] **M5 — Decision plane.** Warm InventoryManager (newsvendor), CohortPlacer
      (shape pools, finish-time cohorts, residual-work drain, cache affinity, surge
      lanes), two-loop Controller w/ hysteresis + token buckets, fallback chains,
      breakers, QoS lanes, DeadlineShifter, two-knob config derivation.
      Gate: `go test -race ./internal/{inventory,placer,controller,qos,config}/...`.
- [x] **M6 — Wind Tunnel.** SimCloud (scriptable physics), SimWorkload (waves, crons,
      traces, oracle-error), SimCell, scenario YAML format + runner + invariant
      checkers I1–I6.
      Gate: `go test -race ./internal/sim/... ./internal/scenario/...` + smoke scenario.
- [x] **M7 — Scenario suite.** All 12 scenarios of goal §5 pass with invariants; fuzz
      budget; determinism double-run across full suite.
      Gate: `make scenarios` green.
- [x] **M8 — Fake AWS + provider.** Fake EC2/ASG/Fleet HTTP server (scriptable ICE,
      partial fills, throttling); AWS provider on aws-sdk-go-v2; contract tests both
      run against fake server; live smoke behind `-tags e2e_aws`.
      Gate: `make contract-aws`.
- [x] **M9 — Cell & kwok.** Cell agent on client-go (informers, taints, node lifecycle);
      kwok-backed integration test (`kwokctl create cluster --runtime binary`).
      Gate: `make test-kwok`.
- [x] **M10 — E2E-B.** Real binaries as separate processes: brain + cell vs kwok
      cluster + fake AWS; recorded demand trace replayed; report artifact (p95
      time-to-start per class, cost proxy, zero PROTECTED terminations, order-book
      audit clean).
      Gate: `make e2e` writes report to disk, assertions pass.
- [x] **M11 — Ops & OSS posture.** Prometheus metrics, health endpoints, slog,
      graceful freeze, config validation, README, runbook, roadmap, changelog,
      CONTRIBUTING/SECURITY/CoC, CI workflow, goreleaser snapshot.
      Gate: `make release-snapshot` produces artifacts; `make demo` human-readable.
- [x] **M12 — Definition of Done.** Clean clone in fresh temp dir: `make verify` and
      `make demo` green; README quickstart reproduces demo; outputs pasted under
      `## DONE`.

## Gate outputs (M0–M8)

- `go test -race ./...` — 14 packages ok (clock, config, contracts, inventory,
  ledger, oracle, orderbook, placer, provider/aws, provider/fakeaws, qos,
  recorder, scenario, sim/engine); race detector on everywhere.
- Fuzz: `FuzzGuard` 15s clean, `FuzzOrderBook` 15s clean, `FuzzFaultStorm`
  25s clean (random ICE/throttle/reclaim/phantom/partial-fill schedules,
  invariants held on every seed).
- `./bin/buildflow sim run --all --check-determinism` — all 13 scenarios
  PASS with double-run hash equality (I6):
  monday_0855 (p95 interactive 14.2s, 676 host-hours), ice_windup (p95
  1m36s), large_tier_starvation (8x p95 wait bounded), thrash_lull (zero
  launches/terminations in the lull), region_shortage_degrade (legible
  degradation, zero ghost asks), brain_kill_midwave (zero kills, full
  recovery), spot_reclaim_storm (budgeted requeues), oracle_wrong ×2,
  cell_failover (no cliff), cache_torch (paced rotation), soak_week (no
  state leaks over 168 simulated hours), scale_stress (12k steps, p95
  32s, 4.9s wall).
- Adversarial review of guard + order book: DR-0002 (2 blockers, 7 majors
  fixed with regression tests).
- AWS provider: 14 contract tests against the fake EC2/ASG server.

## Gate outputs (M9–M10)

- `make test-kwok` — real kube-apiserver via kwokctl (runtime binary):
  7 phases green (host join, pinned pod create, run-to-completion event,
  taints, receipt-gated preempt, snapshot, node delete) in ~8s.
- `make e2e` — three real processes (brain, fakeaws, worldsim) against the
  kwok apiserver: 60-step recorded trace replayed through ingest; report
  artifact at artifacts/e2e-report.json — p95 interactive 2.16s (SLO 30s),
  0.04 host-hours, zero PROTECTED terminations (all 6 finished), order-book
  audit clean, 363 flight-ledger records; graceful-freeze shutdown wrote
  the report (N2). 64s wall.

## Decision log
See `docs/decisions/`. Every significant tradeoff gets a record.

## Out of scope for v1 (documented in docs/roadmap.md)
- Checkpoint snapshot engine (contract enforcement real; CHECKPOINTABLE degrades to
  RESTARTABLE per design §4.4).
- Learned/ML oracles (statistical implementations ship; interface model-ready).
- Global optimizer beyond weighted routing for federation.
- Non-AWS providers.

## DONE

All §8 gates executed from a clean clone in a fresh temp directory
(`git clone /Users/nisa/Desktop/buildflow buildflow && cd buildflow`; the
clone URL is the local repo — the only substitution for the unpublished
GitHub origin, per goal §1.2's closest-honest-substitute rule).

### 1. `make verify` (single entrypoint) — GREEN, exit 0

Runs: gofmt + vet + golangci-lint; unit/property tests with `-race`
(17 packages); fuzz budget (FuzzOrderBook, FuzzGuard, FuzzFaultStorm — the
fault storm double-runs every input for I6); the full 13-scenario suite
with I1–I6 and determinism double-run; AWS contract tests against the fake
server; the kwok-backed cell integration test; live-local E2E-B with its
report artifact. Output tail:

```
all 13 scenario(s) green; determinism double-run: true
ok   github.com/buildflow-dev/buildflow/internal/provider/aws       1.417s
ok   github.com/buildflow-dev/buildflow/internal/provider/fakeaws   1.639s
ok   github.com/buildflow-dev/buildflow/test/kwok                   8.011s
ok   github.com/buildflow-dev/buildflow/test/e2e                   63.703s
VERIFY: all gates green
verify exit: 0
```

Scenario suite (from the same run): monday_0855 p95 14.196s vs 2m SLO at
676 host-hours; ice_windup p95 1m36s with zero ghost asks; scale_stress
12k steps / 39,540 events in 2.27s wall; soak_week 168 simulated hours,
no state leaks; all 13 PASS with byte-identical double-run hashes.

### 2. `make demo` — GREEN, exit 0

Narrated, human-readable end-to-end run of monday_0855, ice_windup, and
brain_kill_midwave with live numbers and I6 hashes. Demo determinism
hashes in the clean clone (d9e642eaab4c32ea…, b07fefc0f99ada26…,
5b76d43ad50c4c75…) are byte-identical to the development checkout —
determinism holds across machines-of-the-same-binary, not just reruns.

### 3. README quickstart reproduces the demo

Executed verbatim (clone → `cd buildflow` → `make demo`): identical demo
output, exit 0.

### 4. v1.0.0 readiness

- `CHANGELOG.md` written; `docs/compatibility.md` states the SemVer
  surfaces (config, recorder schema, CLI, metrics).
- `./bin/buildflow version` works (prints the git-derived version; v1.0.0
  after tagging).
- `make release-snapshot` in the clean clone: exit 0, four platform
  archives + sha256 checksums in `dist/`, reproducible flags (-trimpath,
  pinned mod timestamp).
- Operator runbook at `docs/runbook.md` (metrics that matter, failure
  modes, "brain died: fleet frozen, builds safe").
- `docs/roadmap.md` documents every goal §4 boundary (checkpoint engine
  degradation, statistical oracles, federation optimizer, AWS-only).

### 5. Decision log

`docs/decisions/DR-0001…DR-0005`: layout/binary strategy, guard+order-book
hardening (adversarial review 1), process topology, dependency choices,
determinism hardening (adversarial review 2). Zero questions were asked of
the human.

### 6. History and agents

`git log`: 17 commits, Conventional Commits, every commit verified to
build and vet green in a scratch worktree (`ALL 17 COMMITS GREEN`).
`.claude/agents/` ships the four project subagents actually used
(go-implementer, adversarial-reviewer, scaffolder, doc-writer).
