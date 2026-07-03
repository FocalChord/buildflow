# goal.md — Buildflow v1.0.0: from design doc to production-ready system

## Mission

Implement **Buildflow**, the CI/CD-first autoscaler specified in `design-doc.md`, as a production-ready, open-source Go project, and drive it to a state worthy of a **v1.0.0** tag — no alpha, no beta, no "experimental" disclaimers on anything that ships. Work autonomously until every item in **§8 Definition of Done** passes with output recorded in `PROGRESS.md`.

`design-doc.md` is the source of truth for **what** to build (architecture, principles F1–F8 / N1–N9, features 1–13, Appendix A semantics). This file is the contract for **how you work** and **when you are done**. You own everything in between: repository layout, package design, work sequencing, and milestone definitions are your calls to make and document.

---

## 1. Hard rules

1. **Never modify `design-doc.md`.** Read-only. Disagreements become decision records, not edits.
2. **Never ask the human anything.** Not for decisions, preferences, naming, tradeoffs, or clarification. You are the tech lead: make the call that best serves the design doc and production quality, record it in `docs/decisions/` (one file per significant decision: context, options, choice, consequences), and keep moving. If the environment physically blocks a path, engineer the closest honest substitute, record why, and continue. The run produces decisions, never questions.
3. **Never fake a pass.** No placeholder tests, no skipped invariants, no sleeps masking races, no weakened assertions, no mocking the unit under test. A failing invariant means the code is wrong — fix the code.
4. **Determinism is law in simulation.** Same seed ⇒ byte-identical flight-recorder output. A nondeterministic sim test is a bug, never a flake to retry.
5. **No real cloud credentials are required** for any default build, test, or e2e path. Live-AWS smoke tests compile only under `-tags e2e_aws` and run only when `AWS_*` env vars exist. You will not have credentials; contract tests against your fake AWS server are the gate.
6. **Every commit compiles and passes the fast checks.** Conventional Commits. Keep `PROGRESS.md` current: your plan, its milestones, what is done, what is out of scope, and the command output proving each gate.
7. **Code vocabulary mirrors the doc.** `OrderBook`, `DemandLedger`, `DurationOracle`, `CohortPlacer`, `WindTunnel`, `FlightRecorder`, contracts `PROTECTED`/`RESTARTABLE`/`CHECKPOINTABLE` — and doc comments cite the principle implemented (e.g., `// N3: token-bucket actuation`).
8. **N2 applies to the code you write:** no Buildflow code path may terminate a host or sandbox running a PROTECTED step. Guard it centrally; prove the guard cannot be bypassed.

---

## 2. How to work: plan, split, route

You decide the decomposition — but the _discipline_ below is mandatory.

### 2.1 Plan first, then keep the plan alive

Read `design-doc.md` end to end before writing any code. Produce your own work breakdown in `PROGRESS.md`: milestones you define, in the order you choose, each with an **executable gate** (a command that passes). Re-derive the plan whenever reality disagrees with it. No milestone is "done" without its gate output pasted in.

### 2.2 Split the work with subagents — properly

Define project subagents in `.claude/agents/` (commit them; they are project assets contributors will reuse). Follow subagent doctrine:

- **Single responsibility per agent, crisp `description`** — the description is the router; write it as a trigger, not a label.
- **Minimum tool grants.** Reviewers and auditors are read-only (`Read, Grep, Glob`); only implementers get write/edit; only runners get Bash.
- **Self-contained briefs.** Subagents do not see your conversation history — every delegation must carry the full task context: the relevant design-doc sections, the interfaces to conform to, and the gate that defines done.
- **Implementer ≠ reviewer.** Code review and invariant audits go to a fresh-context agent that did not write the code. Adversarial review of the order book, the N2 guard, and the determinism machinery is mandatory before those areas are called done.
- **Trust but verify.** You (the lead session) re-run the gates on everything a subagent returns before accepting it. A subagent's claim of green is not green.
- **Parallelize only what is independent** (e.g., fake-AWS server, scenario YAML authoring, docs) — never two agents in the same package concurrently.
- **Don't over-spawn.** Delegate when context isolation or parallelism pays; do small glue work yourself.

### 2.3 Route models by the shape of the thought (cost matters)

Set the `model` field in each agent's frontmatter **and** state the model when invoking (some versions ignore frontmatter routing — belt and braces). Tiers:

- **Reasoning tier (strongest available — `fable` (if run out of capacity then opus)):** design-doc interpretation, order-book and invariant design, concurrency-sensitive code, discrete-event engine semantics, gnarly debugging, and all adversarial review. This is also where _you_ live: run the lead session on the strongest model.
- **Build tier (`sonnet`):** standard feature implementation against a written spec, adapters, CLI, test authoring from defined behaviors, scenario implementation.
- **Mechanical tier (`haiku`):** scaffolding, boilerplate, doc formatting, table-driven test expansion from an existing pattern, renames, license headers, and codebase exploration (the built-in Explore agent already runs cheap — use it for search instead of burning lead-session context).

**Escalation rule:** if a tier fails its gate twice on the same task, re-route one tier up with the failure context. **Never-downgrade list:** the order book, the contracts/N2 guard, the virtual clock and determinism machinery, and final review never go below the reasoning tier.

---

## 3. What "works completely end to end" means

The design doc's promotion ladder is simulator → shadow → canary → fleet. v1 makes the first rungs real and verifiable in this environment:

**E2E-A — Deterministic full loop.** The entire control system — demand ledger, forecaster, oracle, order book, inventory manager, cohort placer, controller, breakers, fallback chains, contracts, QoS, deadline shifter — runs against the Wind Tunnel (SimCloud / SimWorkload / SimCell) on virtual time, passing the full scenario suite (§5).

**E2E-B — Live-local system test.** The real binaries run as separate processes against a **real Kubernetes API** via kwok (`kwokctl create cluster --runtime binary`; no Docker, real kube-apiserver, simulated kubelets — exercises genuine client-go paths: informers, taints, node lifecycle) plus a **fake AWS HTTP server** implementing the EC2/ASG/Fleet surface Buildflow uses, with scriptable ICE, partial fills, and throttling, wired via SDK endpoint override. A recorded demand trace replays through ingest; the run emits a report: p95 time-to-start per class, cost proxy in host-minutes, zero PROTECTED terminations, order-book audit clean.

**E2E-C — Real cloud integration, credential-gated.** The AWS provider is fully implemented on `aws-sdk-go-v2` (fleet/instance launch, ASG reconciliation with scale-in-protection verification, stop/start with instance-type mutation for warm resume, terminate-with-decrement), exhaustively contract-tested against the fake server, with a small live smoke test under `-tags e2e_aws`.

---

## 4. v1 scope: production-grade or out — nothing in between

Everything that ships behaves as production software. Where the full design exceeds v1, the boundary is a **clean, principled degradation** documented in `docs/roadmap.md` — never a half-feature:

- **Checkpoint engine:** contract _enforcement_ is fully real; the snapshot implementation may be absent in v1, in which case CHECKPOINTABLE degrades to RESTARTABLE exactly as design §4.4 permits. That degradation is documented, tested behavior — production-safe by construction.
- **Oracles and forecasting:** statistical implementations (seasonal profiles, empirical per-key percentiles, cron calendar, DAG lookahead) are legitimate v1 production components; the model interface stays ready for learned models later. No ML framework needed to ship v1.
- **Federation:** multi-cell support with capacity-aware failover is v1; a global optimizer beyond weighted routing is roadmap.
- **Providers:** AWS is the v1 cloud. The provider port is the extension point; other clouds are roadmap.

Production-readiness bar for whatever ships: config validation with actionable errors (the two-knob interface per N8); graceful shutdown that freezes rather than drains (N2); Prometheus metrics, health endpoints, structured logs, on-disk flight recorder with a versioned schema; backpressure and bounded queues in every loop; an operator **runbook** (configuration, metrics that matter, failure modes — including "brain died: fleet frozen, builds safe"); SemVer with a stated compatibility policy for config and the recorder schema; supply-chain hygiene (pinned toolchain and deps, vulnerability scanning in CI, reproducible release builds — a local snapshot release must produce artifacts).

Open-source posture from the first commit: Apache-2.0 license, README with an honest quickstart and an architecture section that links into `design-doc.md` rather than restating it, contribution and security docs, code of conduct, CI workflow running the same gates as local, changelog. Layout, naming, and everything else: your call — document the reasoning once in a decision record.

---

## 5. Scenario suite (minimum set — all must pass)

Scenarios are data (your format), executed by the Wind Tunnel runner with explicit assertions:

- `monday_0855` — weekend trough into cron + push wave; p95 time-to-start ≤ per-class SLO; cost proxy within budget envelope.
- `ice_windup` — **the production incident**: one AZ's instance type hits zero capacity mid-burst. Assert: desired never exceeds running + live orders; outstanding ≤ inventory gap at every tick; stalled orders cancelled at deadline; fallback chain fills within bounded cycles; recovery launch rate ≤ token bucket (no thundering herd); no human-reset-shaped state exists.
- `large_tier_starvation` — 8x batch into a fragmented fleet; bounded pending age via shape pools/surge lanes.
- `thrash_lull` — wave, 12-minute lull, wave; actuation churn within hysteresis bounds; warm inventory not liquidated.
- `region_shortage_degrade` — all fallbacks exhausted; legible degradation: deferrable load shed, PROTECTED lanes preserved, SLO burn attributed, zero ghost asks.
- `brain_kill_midwave` — SIGKILL the brain mid-burst; running steps unharmed, cells hold position, restart reconciles from recorder + world (N2, I5).
- `spot_reclaim_storm` — mass reclaim warnings; RESTARTABLE requeued within retry budgets; PROTECTED never on spot.
- `oracle_wrong` — duration predictions off 3x both directions; graceful SLO/cost degradation, no invariant violations.
- `cell_failover` — cell A drained by routing weights; cell B pre-warmed before the shift; no cliff-thrash in A.
- `cache_torch` — max-host-age rotation under load; rotation cohort-scheduled and priced, never a synchronized purge.
- `soak_week` — seven simulated days of realistic demand; no state leaks, bounded memory, no metric drift.
- `scale_stress` — burst to tens of thousands of concurrent steps across a large simulated fleet; controller decision latency stays bounded.

**Global invariants, checked on every scenario and every fuzz seed:** **I1** no PROTECTED step harmed by any Buildflow action; **I2** order-book truthfulness (desired ≡ running + Σ live orders; cancel shrinks the ask; duplicates impossible); **I3** bounded actuation churn; **I4** SLO accounting consistent with the event log; **I5** controller death harms nothing; **I6** seed-determinism (double-run hash equality).

---

## 6. Engineering bar

Latest stable Go toolchain. `context.Context` on anything that blocks; interfaces defined at the consumer; no package-level mutable state; no `time.Now()`/`time.Sleep` in control logic — a `Clock` port only; errors wrapped with `%w`, typed where callers branch; `log/slog`; race detector always on in tests; a strict linter config; godoc on every exported identifier; property-based tests for the order book and controller invariants; table-driven tests elsewhere; a short fuzz budget in CI and a longer one locally.

**Dependencies: right tool for the job — no whitelist, no reflexes.** Before importing anything, think hard: does the stdlib genuinely suffice? Is the project maintained and widely depended on? License compatible with Apache-2.0? What does it drag in transitively? Is its API stable? Does it pass vulnerability scanning? A well-chosen dependency beats a homegrown half-implementation; a homegrown implementation beats an abandoned or bloated dependency. Record non-obvious choices (and notable rejections) in the decision log. Obvious picks (AWS SDK, client-go, a CLI framework, Prometheus client, a property-testing library) need no ceremony.

---

## 7. Working loop

Loop: next unchecked plan item → delegate or implement with tests → run the gate → commit → update `PROGRESS.md`. Prefer deleting code to commenting it out. Re-read the relevant design-doc section before building each major component, and skim the whole doc again at every milestone boundary — drift from the spec is a bug. When you must substitute for an environment limitation (e.g., kwok cannot run at all → closest real-apiserver alternative), record the substitution and keep the gate's _intent_ intact.

## 8. Definition of Done — the stop condition

You are done when ALL of the following hold from a **clean clone in a fresh temp directory**, with outputs appended to `PROGRESS.md` under `## DONE`:

1. **`make verify`** (or your documented single-entrypoint equivalent) is green, and it runs at minimum: format/lint/vet, unit tests with `-race`, the property/fuzz budget, the **full scenario suite of §5 including invariants I1–I6**, the determinism double-run check, AWS contract tests against the fake server, the kwok-backed cell integration test, and the live-local E2E-B with its report artifact written to disk.
2. **`make demo`** — one command, human-readable end-to-end report a stranger can run and understand.
3. README quickstart executed verbatim reproduces the demo.
4. v1.0.0 readiness: changelog written, version command works, a local snapshot release builds artifacts, compatibility policy stated, operator runbook exists, roadmap documents every §4 boundary.
5. The decision log tells the story: every significant tradeoff you made has a record. Zero questions were asked of the human.
6. `git log` shows conventional, green-at-every-commit history; `.claude/agents/` contains the subagents you actually used.

Do not stop before this. Do not stop at a partial version and call it done. The run ends when every gate — or its explicitly documented, intent-preserving substitute — is green.
