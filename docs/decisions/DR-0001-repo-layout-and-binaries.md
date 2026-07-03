# DR-0001: Repository layout, module path, and binary strategy

## Context
goal.md delegates repo layout, package design, and naming to the implementer.
E2E-B requires "real binaries run as separate processes" (brain + cell vs kwok +
fake AWS). Open-source posture requires a releasable artifact set.

## Options
1. Multiple `cmd/` mains (buildflowd, buildflow-cell, buildflow-sim, fakeaws).
2. One multi-command binary `buildflow` (subcommands: brain, cell, sim, fakeaws,
   version, demo) invoked as separate OS processes.

## Choice
Option 2. One binary, many subcommands.

- E2E-B's intent is process isolation and real IPC boundaries, which separate
  *processes* of one binary satisfies exactly (each subcommand runs its own
  process with its own lifecycle, signals, and ports).
- One artifact simplifies release, checksums, and the quickstart.
- Subcommands share config loading and observability setup without a shared
  daemon framework package.

Module path: `github.com/buildflow-dev/buildflow` (neutral org-style path; the
project is self-contained and does not require the path to resolve for builds).

Layout: `cmd/buildflow` (single main), `internal/` for all packages (no public
API commitment at v1 — SemVer applies to config, CLI, and recorder schema, not
Go API; recorded in the compatibility policy), `scenarios/` for scenario data,
`docs/` for decisions/runbook/roadmap, `.claude/agents/` for project subagents.

## Consequences
- Adding a public Go API later is a deliberate v2 decision (move packages to `pkg/`).
- `go install github.com/buildflow-dev/buildflow/cmd/buildflow` is the install path
  once the repo is published under that org.
