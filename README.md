# Buildflow

[![ci](https://github.com/FocalChord/buildflow/actions/workflows/ci.yml/badge.svg)](https://github.com/FocalChord/buildflow/actions/workflows/ci.yml)
[![release](https://img.shields.io/github/v/release/FocalChord/buildflow)](https://github.com/FocalChord/buildflow/releases)
[![license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

**A CI/CD-first autoscaler.** Buildflow scales build fleets from inside
the CI control plane — where cron calendars, pipeline DAGs, and webhooks
make the future visible — instead of reacting to cluster state after pods
appear. It exists to hold three properties at once: **start fast, never
kill, waste nothing.**

The full argument for the design is [design-doc.md](design-doc.md); this
README covers running it. In one paragraph: demand is forecast by a
[ledger](internal/ledger) fed from four horizons and corrected by a fast
reactive loop (F1); warm capacity is sized per pool as a newsvendor
problem from the class SLO (F3); placement and scaling are one decision —
steps pack into finish-time cohorts so machines drain together (F4); every
step carries an interruptibility contract, and a central guard makes it
structurally impossible for any Buildflow code path to harm a `PROTECTED`
step (F5, N2); capacity moves through a truthful [order
book](internal/orderbook) whose ask can never exceed the inventory gap —
the anti-windup that turns a real production incident into a regression
test (I2); and the whole control system runs deterministically in its own
[Wind Tunnel](internal/scenario) simulator, where the same seed produces
byte-identical decision ledgers (N9, I6).

## Quickstart

Requires the Go toolchain version pinned in [go.mod](go.mod) and `make`.

```sh
git clone https://github.com/FocalChord/buildflow.git
cd buildflow
make demo
```

`make demo` builds the binary and runs three headline scenarios on the
Wind Tunnel with narration: the Monday-morning wave, the ICE-windup
production incident, and a brain kill mid-burst. Hours of simulated fleet
time execute in seconds; every number is computed live and every run is
reproducible from its seed.

Explore further:

```sh
make scenarios                                  # all 13 worlds, invariants I1–I6, determinism double-run
./bin/buildflow sim run --scenario ice_windup   # one world, in detail
./bin/buildflow sim run --all --report out.json # machine-readable results
make verify                                     # the full release gate (see below)
```

## What's in the box

| Piece | Where | Design section |
| --- | --- | --- |
| Demand ledger & forecaster | `internal/ledger` | feature 1, F1 |
| Duration & outcome oracle | `internal/oracle` | feature 2, P4 |
| Order book (anti-windup) | `internal/orderbook` | §4.8, I2 |
| Interruptibility contracts & N2 guard | `internal/contracts` | §4.4, F5, N2 |
| Warm inventory manager (newsvendor) | `internal/inventory` | feature 4, F3 |
| Cohort placer & deadline shifter | `internal/placer` | feature 5 & 9, F4 |
| QoS fairness lanes | `internal/qos` | feature 10, N7 |
| Two-loop controller, breakers, fallback chains | `internal/controller` | feature 11, N3, N4 |
| Flight recorder (versioned, replayable) | `internal/recorder` | feature 12, N5 |
| Wind Tunnel: SimCloud/SimWorkload/SimCell | `internal/sim`, `internal/scenario` | feature 13, N9 |
| AWS provider + fake AWS server | `internal/provider` | feature 3, N4 |
| Kubernetes cell adapter (client-go) | `internal/cell` | §4.6, F8 |
| Two-knob config (SLO + posture) | `internal/config` | §4.7, N8 |

## Container image

Multi-arch images (linux/amd64, linux/arm64) are published to GitHub
Container Registry on every release:

```sh
docker pull ghcr.io/focalchord/buildflow:latest
docker run --rm ghcr.io/focalchord/buildflow:latest sim run --all --scenarios /scenarios
```

## Deploying to Kubernetes

Ready-to-adapt Kustomize manifests live in [deploy/](deploy/):

```sh
kubectl apply -k deploy/shadow   # observe-only: full brain, zero actions (N5)
kubectl apply -k deploy/live     # the acting control plane for a Buildflow-owned pool
```

Shadow mode is the intended first step when an incumbent autoscaler owns
the fleet: list/watch-only RBAC, no cloud credentials, every would-be
action recorded to the flight ledger, and `buildflow shadow analyze`
compares Buildflow's decisions with what the incumbent actually did. See
[deploy/README.md](deploy/README.md) and the runbook's Shadow section.

## Running it for real

The operator surface is deliberately small (N8): per step class, a
p95 time-to-start SLO and a budget posture — everything else is derived.

```yaml
# buildflow.yaml
version: 1
cells: [{name: cell-a, weight: 1}]
classes:
  interactive: {slo_p95_time_to_start: "10s", posture: aggressive}
  scheduled:   {slo_p95_time_to_start: "5m",  posture: balanced}
pools:
  - tier: 4
    arch: arm64
    lane: ondemand
    slots_per_host: 4
    max_host_age: "72h"
    fallback:
      - {instance_type: m7g.4xlarge, zone: us-east-1a}
      - {instance_type: m7g.4xlarge, zone: us-east-1b}
      - {instance_type: m6g.4xlarge, zone: us-east-1a}
tenancy: {burst_credits: 2000, refill_per_minute: 400}
```

```sh
buildflow brain --config buildflow.yaml \
  --kubeconfig $KUBECONFIG --cell cell-a \
  --recorder /var/lib/buildflow/flight.jsonl \
  --ingest 127.0.0.1:7070 --ops 127.0.0.1:9090
```

Steps arrive as `POST /v1/steps` on the ingest address; metrics and
health live on the ops address. The [runbook](docs/runbook.md) covers the
metrics that matter, the failure modes, and why a dead brain is a
non-incident (fleet frozen, builds safe — N2).

The end-to-end system test (`make e2e`) runs the real binaries as
separate processes against a real Kubernetes API server ([kwok](https://kwok.sigs.k8s.io/),
no Docker) and a fake AWS HTTP server — no cloud credentials are required
for any default build, test, or e2e path. Live-AWS smoke tests exist
behind `-tags e2e_aws` and run only when `AWS_*` credentials are present.

## Verification

`make verify` is the single entry point CI runs; it is the release gate:

- format, vet, strict lint
- unit and property tests with the race detector
- the fuzz budget (order book, N2 guard, fault storms)
- the full 13-scenario Wind Tunnel suite with invariants I1–I6 and the
  determinism double-run
- AWS contract tests against the fake server
- the kwok-backed cell integration test
- the live-local E2E with its report artifact

## Documentation

- [design-doc.md](design-doc.md) — why each component exists
- [docs/runbook.md](docs/runbook.md) — operating it
- [docs/roadmap.md](docs/roadmap.md) — v1 boundaries and what's next
- [docs/compatibility.md](docs/compatibility.md) — SemVer surfaces
- [docs/decisions/](docs/decisions/) — the decision log
- [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md),
  [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)

## License

[Apache-2.0](LICENSE).
