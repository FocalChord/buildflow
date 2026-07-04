# Changelog

All notable changes to Buildflow are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning
follows [SemVer](https://semver.org) with the compatibility policy in
[docs/compatibility.md](docs/compatibility.md).

## [1.2.1] - 2026-07-04

### Fixed
- Bumped golang.org/x/net to v0.55.0 (transitive via client-go):
  govulncheck-reported GO-2026-5026 and the HTTP/2 SETTINGS frame issue;
  release artifacts from this version onward carry the patched module.
- CI installs golangci-lint via `go install` (the raw install-script URL
  broke on runners).

## [1.2.0] - 2026-07-04

### Added
- Published to GitHub with free CI and distribution: multi-arch container
  images (linux/amd64, linux/arm64) on ghcr.io built by the release
  workflow, GitHub Releases with binaries and checksums via goreleaser.
- `deploy/`: Kustomize manifests for both deployment modes — `shadow/`
  (read-only RBAC, no cloud credentials, PVC-backed flight recorder) and
  `live/` (least-privilege write RBAC, ingest Service, IRSA seam).
- In-cluster Kubernetes auth: empty `--kubeconfig` (shadow) and bare
  `--cell <name>` (brain) use the pod ServiceAccount.

### Changed
- Module path is now `github.com/FocalChord/buildflow` (the published
  location); generic examples replaced environment-specific ones.

## [1.1.0] - 2026-07-04

### Added
- **Shadow mode** (`buildflow shadow run` / `buildflow shadow analyze`),
  the promotion-ladder rung between the Wind Tunnel and a canary cell
  (design N5): the full brain runs against a live cluster — real node and
  pod informers over an incumbent autoscaler's fleet (e.g. Escalator's
  label-selected node groups), real demand from workload pods — and
  records every decision as a `shadow.intent` flight record instead of
  acting. The incumbent's own behavior (drain taints, untaints, node
  lifecycle) is recorded as `shadow.observed` events, so one ledger holds
  both actors; the analyzer compares them: per-node taint/untaint churn,
  would-be orders/drains vs actual scaling, real vs shadow time-to-start,
  and Buildflow's target-vs-actual capacity posture. The Kubernetes client
  is used exclusively for list/watch — a test asserts zero mutating verbs
  across the full control loop, including the N2-guarded terminate path.
- `Virtual` clock is now safe for concurrent readers.

## [1.0.0] - 2026-07-04

First production release: the complete CI/CD-first autoscaler specified in
[design-doc.md](design-doc.md).

### Added
- **Control plane**: demand ledger with four forecast horizons (weekly
  seasonal EWMA, cron calendar, pipeline-DAG lookahead, leading
  indicators); empirical per-step duration/outcome oracle; newsvendor warm
  inventory sizing with asymmetric hysteretic shrink; cohort placer
  (shape-segregated pools, finish-time cohorts, residual-work drain
  selection, cache affinity, deadline shifting); two-loop controller with
  per-rung circuit breakers, ordered fallback chains, and token-bucket
  actuation; per-tenant QoS metering.
- **Safety**: interruptibility contracts (PROTECTED / RESTARTABLE /
  CHECKPOINTABLE) with a central N2 termination guard — unforgeable
  single-spend receipts gate every destructive call; CHECKPOINTABLE
  degrades to RESTARTABLE in v1 (no checkpoint engine — see roadmap).
- **Order book**: truthful capacity ledger; the ask can never exceed the
  inventory gap (the ICE-windup incident is structurally impossible).
- **Wind Tunnel**: deterministic discrete-event simulator (SimCloud,
  SimWorkload, SimCell) running the 13-scenario regression suite with
  global invariants I1–I6 checked on every run, plus property-based fault
  storms; same seed produces byte-identical flight-recorder output.
- **Flight recorder**: versioned JSONL decision ledger
  (`buildflow.flight/v1`) that doubles as the replay trace format.
- **Providers**: AWS on aws-sdk-go-v2 (CreateFleet instant, receipt-gated
  terminate/stop, stop/start warm resume with instance-type mutation, ASG
  scale-in-protection reconciliation, spot-reclaim detection), contract-
  tested against an in-repo fake EC2/ASG server with scriptable faults.
- **Kubernetes cell adapter** on client-go (informers, taints, node
  lifecycle), integration-tested against a real kube-apiserver via kwok.
- **Operations**: two-knob configuration (per-class SLO + budget posture)
  with strict validation and derived internals; Prometheus metrics; health
  endpoints; structured logs; graceful freeze on shutdown; operator
  runbook.
- **Tooling**: `buildflow sim`, `buildflow demo`, `buildflow fakeaws`,
  `buildflow brain`, `buildflow worldsim`, `buildflow version`.
