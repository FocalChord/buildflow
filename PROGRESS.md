# PROGRESS — Buildflow v1.0.0

Working plan for implementing `design-doc.md` per `goal.md`. Kept current at every
milestone boundary. Each milestone has an **executable gate**; a milestone is done only
when its gate output is pasted under it.

## Milestones

- [ ] **M0 — Bootstrap.** Repo layout, Apache-2.0, module, Makefile, lint config, CI
      workflow, decision records, subagents.
      Gate: `make check` (fmt+vet+lint on empty skeleton) green; first commit.
- [ ] **M1 — Deterministic kernel.** `Clock` port (real + virtual), discrete-event
      engine, seeded RNG streams, FlightRecorder with versioned schema.
      Gate: `go test -race ./internal/{clock,sim/engine,recorder}/...` incl. determinism
      double-run hash test.
- [ ] **M2 — Contracts & N2 guard.** PROTECTED/RESTARTABLE/CHECKPOINTABLE, central
      termination guard with unforgeable tickets; CHECKPOINTABLE→RESTARTABLE degradation.
      Gate: `go test -race ./internal/contracts/...` incl. guard-bypass proof tests.
- [ ] **M3 — Order book.** Truthful capacity ledger: desired ≡ running + Σ live orders;
      idempotent orders; cancel shrinks ask; anti-windup (ICE incident machinery).
      Gate: `go test -race ./internal/orderbook/...` incl. property tests (rapid).
- [ ] **M4 — Demand & prediction.** DemandLedger (4 horizons), Forecaster (seasonal +
      cron + DAG lookahead + leading indicators), DurationOracle (empirical percentiles,
      error injection port).
      Gate: `go test -race ./internal/{ledger,oracle}/...`.
- [ ] **M5 — Decision plane.** Warm InventoryManager (newsvendor), CohortPlacer
      (shape pools, finish-time cohorts, residual-work drain, cache affinity, surge
      lanes), two-loop Controller w/ hysteresis + token buckets, fallback chains,
      breakers, QoS lanes, DeadlineShifter, two-knob config derivation.
      Gate: `go test -race ./internal/{inventory,placer,controller,qos,config}/...`.
- [ ] **M6 — Wind Tunnel.** SimCloud (scriptable physics), SimWorkload (waves, crons,
      traces, oracle-error), SimCell, scenario YAML format + runner + invariant
      checkers I1–I6.
      Gate: `go test -race ./internal/sim/... ./internal/scenario/...` + smoke scenario.
- [ ] **M7 — Scenario suite.** All 12 scenarios of goal §5 pass with invariants; fuzz
      budget; determinism double-run across full suite.
      Gate: `make scenarios` green.
- [ ] **M8 — Fake AWS + provider.** Fake EC2/ASG/Fleet HTTP server (scriptable ICE,
      partial fills, throttling); AWS provider on aws-sdk-go-v2; contract tests both
      run against fake server; live smoke behind `-tags e2e_aws`.
      Gate: `make contract-aws`.
- [ ] **M9 — Cell & kwok.** Cell agent on client-go (informers, taints, node lifecycle);
      kwok-backed integration test (`kwokctl create cluster --runtime binary`).
      Gate: `make test-kwok`.
- [ ] **M10 — E2E-B.** Real binaries as separate processes: brain + cell vs kwok
      cluster + fake AWS; recorded demand trace replayed; report artifact (p95
      time-to-start per class, cost proxy, zero PROTECTED terminations, order-book
      audit clean).
      Gate: `make e2e` writes report to disk, assertions pass.
- [ ] **M11 — Ops & OSS posture.** Prometheus metrics, health endpoints, slog,
      graceful freeze, config validation, README, runbook, roadmap, changelog,
      CONTRIBUTING/SECURITY/CoC, CI workflow, goreleaser snapshot.
      Gate: `make release-snapshot` produces artifacts; `make demo` human-readable.
- [ ] **M12 — Definition of Done.** Clean clone in fresh temp dir: `make verify` and
      `make demo` green; README quickstart reproduces demo; outputs pasted under
      `## DONE`.

## Decision log
See `docs/decisions/`. Every significant tradeoff gets a record.

## Out of scope for v1 (documented in docs/roadmap.md)
- Checkpoint snapshot engine (contract enforcement real; CHECKPOINTABLE degrades to
  RESTARTABLE per design §4.4).
- Learned/ML oracles (statistical implementations ship; interface model-ready).
- Global optimizer beyond weighted routing for federation.
- Non-AWS providers.
