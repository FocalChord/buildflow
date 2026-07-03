# Contributing to Buildflow

Thanks for considering a contribution. Buildflow is a control system for
other people's builds; the bar is correspondingly unforgiving.

## Ground rules

- **Determinism is law in simulation.** Same seed ⇒ byte-identical
  flight-recorder output. No `time.Now()`, `time.Sleep`, map-iteration
  effects, or unseeded randomness in control logic — a `Clock` port and
  named RNG streams only. A nondeterministic sim test is a bug, never a
  flake to retry.
- **N2 applies to your code.** No code path may terminate a host or kill
  a sandbox without a guard receipt spent at the call boundary
  (`contracts.Spend`). If you add a destructive call site, it takes a
  `*contracts.Receipt`.
- **Never fake a pass.** No placeholder tests, no weakened assertions, no
  sleeps masking races, no mocking the unit under test.
- **Vocabulary mirrors the design doc.** `OrderBook`, `DemandLedger`,
  `DurationOracle`, `CohortPlacer`, `WindTunnel`, `FlightRecorder`,
  contracts `PROTECTED`/`RESTARTABLE`/`CHECKPOINTABLE`; doc comments cite
  the principle implemented (e.g. `// N3: token-bucket actuation`).

## Workflow

1. Read the relevant sections of [design-doc.md](design-doc.md) before
   touching a component; drift from the spec is a bug.
2. `make check test` must be green before you push; `make verify` runs
   the full gate set CI runs (scenario suite, fuzz budget, contract
   tests, kwok integration, the live-local E2E).
3. Conventional Commits (`feat:`, `fix:`, `docs:`, `chore:`, `test:`).
   Every commit compiles and passes the fast checks.
4. Significant design tradeoffs get a decision record in
   `docs/decisions/` (context, options, choice, consequences).
5. Changes to the order book, the N2 guard, or the determinism machinery
   require adversarial review by someone who did not write the change.

## Local development

```sh
make check        # fmt + vet + lint
make test         # unit + property tests, -race
make scenarios    # the 13-world Wind Tunnel suite with invariants I1–I6
make fuzz         # short fuzz budget (FUZZTIME=5m make fuzz for a soak)
make test-kwok    # kube integration (needs kwokctl on PATH)
make e2e          # live-local system test (kwok + fake AWS)
make demo         # the narrated demo
```

Go toolchain: the version pinned in `go.mod`. Linting:
`golangci-lint` with the repo's `.golangci.yml`.

## Reporting bugs

For anything that looks like an invariant violation (I1–I6), attach the
scenario seed or the flight-recorder file — every failure reproduces from
one of those. Security issues: see [SECURITY.md](SECURITY.md).
