# Buildflow: A CI/CD-First Autoscaler, Designed From First Principles

_A design document. No diagrams — the argument is the architecture._

---

## 0. How to read this document

Most autoscaler designs open with a component list. This one doesn't, because component lists hide the only thing that matters: _why each component has to exist._ Instead, we take one concrete morning on a CI/CD platform, try to scale it with the dumbest thing that could work, and let every failure force the next piece of the design. By the time the functional and non-functional principles are stated formally (§5), you will have already watched each one get earned. The feature catalog (§6) then names the machinery. Because our platform runs Atlassian's Escalator today, §2 closes by reading Escalator — and our exact production configuration of it — as the industrial-strength version of the naive scaler; that reading is the motivation for everything after. Appendix A then maps every Escalator behaviour and configuration parameter we run onto its Buildflow replacement, or its obituary. Sources are cited throughout as [n] and listed in §9.

The design is written against the reality of a large hosted CI/CD platform: run-to-completion build steps as the unit of work, memory-tiered step sizes (1x/2x/4x/8x), a default two-hour step timeout with an eight-hour extension, single tenants that burst to thousands of concurrent steps, and a fleet federated across multiple clusters. Any platform of this shape — Bitbucket Pipelines, GitHub Actions, GitLab CI, Buildkite — will recognize itself.

---

## 1. The anchor: Monday, 08:55

It is Monday morning. Over the weekend the fleet drained to its trough — a skeleton of machines running weekend stragglers and scheduled jobs. At 08:58, a mega-tenant's nightly-deferred pipelines fire on their cron schedule. At 09:02, the first wave of human pushes lands as three time zones start work simultaneously. Within ten minutes the platform needs capacity for several thousand concurrent steps: mostly small 1x test jobs, a scattering of 4x integration suites, a handful of 8x monorepo builds, and — buried in the wave — production deploy steps that must not, under any circumstances, be killed halfway through.

Here is the gap, stated plainly. We want three things at once:

1. **Every step starts in seconds.** A developer is watching.
2. **No running step ever dies.** A killed build is wasted work, a rerun, and a support ticket; a killed _deploy_ is an incident.
3. **The fleet costs as little as possible.** Capacity that isn't running builds is money on fire.

What we have is a cloud API that takes minutes to deliver a machine, a demand curve we do not control, and a hard rule that we may never reclaim a machine by force. The entire document is about closing that gap. Keep the refrain in mind, because every section returns to it: **start fast, never kill, waste nothing — pick any two, unless you can see the future.**

---

## 2. Attempt zero: the obvious autoscaler

Build the dumbest thing that could work:

> Every 30 seconds: if there are queued steps, add machines. If a machine is empty, remove it.

This is, honestly, most of the industry. It is a reactive threshold scaler, and on a quiet Tuesday it works. On our Monday morning it fails four distinct ways, and each failure is a lesson we will spend the rest of the document answering.

**Failure 1 — the staircase.** At 09:02 the queue explodes. The scaler asks the cloud for 300 machines. They take 40–90 seconds each to boot, join, and pull images — and by the time they're ready, the queue has doubled, so the scaler asks again, and waits again. Reactive scaling of a step-function demand curve produces a _staircase_ of latency: every riser is a machine boot time, and thousands of developers sit on the stairs. This isn't hypothetical tuning trouble; it is structural. Atlassian's Escalator — an autoscaler purpose-built for batch CI workloads — even acquires a _scale lock_ during each resize, doing nothing further until the cloud completes it, which serializes response to a still-growing burst [1]. Depot measured the raw material of each stair: a cold EC2 boot for a CI runner can take 40+ seconds even before the job payload starts [10][11].

**Failure 2 — the stranded stragglers.** At 11:00 the wave subsides. Utilization craters, the scaler wants machines back — but rule two says never kill a running step, so it can only remove _empty_ machines. The default scheduler sprayed steps across the fleet, so almost no machine is empty: hundreds of machines each host one or two remaining steps, each pinned for up to two hours (eight, with the extended timeout). The cost of scale-down is now governed by the _tail of the step-duration distribution multiplied by placement entropy_ — and the scaler has no lever on either. Escalator's whole design concedes this point: it taints machines and waits for pods to complete, because CI jobs "cannot be force-drained" [1]. GitLab's runner autoscaler concedes it even harder: if an instance running a job is interrupted, the job is simply lost, because the runner cannot resume jobs [8].

**Failure 3 — the invisible starvation.** At 09:40 a premium customer launches a batch of 8x steps. Aggregate utilization reads 62% — below any sane scale-up threshold — yet no single machine has a contiguous 8x-sized hole, so the steps sit Pending while the scaler reports a healthy cluster. Aggregate arithmetic cannot see per-machine fragmentation. Escalator's own documentation admits this failure mode and patches it with `scale_on_starve`, which adds _a minimum of one machine per tick_ when an unschedulable pod exists [1] — a trickle against a batch, draining the backlog one machine-boot at a time.

**Failure 4 — the thrash.** Between the 09:00 wave and the 09:45 wave there is a lull. The scaler dutifully begins releasing capacity it will desperately need in twenty minutes, then desperately re-acquires it. Oscillation costs latency _and_ money simultaneously — the worst of both.

### 2.1 The incumbent: Escalator is attempt zero, grown up

We don't have to imagine attempt zero in production, because we run its most honest descendant. Escalator — the batch-optimized node autoscaler built at Atlassian for exactly this platform's workload — is what attempt zero becomes after years of hardening: it fixes precisely one of the four failures and industrializes the other three. It fixed the right one, rule two: Escalator never force-drains, it taints a machine, waits for every step to finish, and only then terminates [1]. That guarantee is why it replaced our hand-rolled lifecycle-hook scaler, and nothing in this document walks it back. But read the other three failures through Escalator's design — with our production configuration as the evidence — and the motivation for a new design writes itself.

**The staircase survives as the scale lock.** During each ASG resize, Escalator acquires a scale lock and does nothing further until the cloud completes the resize or the lock times out [1]. A burst that is still growing gets answered in serialized rounds: our two-minute `scale_up_cool_down_period` sets each round's floor, machine boot time sets its height, and Monday 09:00 climbs the whole staircase. An insufficient-capacity error mid-resize stalls every pending step behind the lock, because there is no fallback chain — one instance family, one ASG, one region [1].

**Stranded stragglers survive as taint-and-wait plus oldest-first.** Never-evict makes drain speed the product of the step-duration tail and placement entropy, and Escalator influences neither. Drain selection is by node _age_, not remaining work, so it will happily taint a machine that accepted a two-hour step thirty seconds ago while a nearly-empty machine keeps taking new work [1]. Our eight-hour extended-timeout flag turns a single step into a machine pinned for a working day. And the guarantee is quietly incomplete: Escalator models CPU and memory only, so on the resource CI actually saturates — disk — the kubelet's disk-pressure eviction still kills builds without Escalator's consent or knowledge.

**Invisible starvation survives as the aggregate — and our config disarms the only patch.** Escalator's brain is one number: total requests over total allocatable, the max of CPU and memory, over a node group assumed homogeneous [1]. Per-machine fragmentation does not exist in that model, so a batch of 8x steps can starve below the threshold indefinitely. The documented patch, `scale_on_starve`, adds a minimum of one node per tick when an unschedulable pod exists [1] — a trickle against a batch. Our production value: `false`. Our largest, most premium step tiers run with no starvation mitigation of any kind.

**Thrash survives as static thresholds tuned by hand.** Our deployment scales up at 90% utilization — ten percent static slack, which is simultaneously far too thin against a Monday wave and pure waste through a Sunday night, because a percentage of _current_ demand is smallest exactly when the next burst is largest. On the way down, below 50% it taints ten machines per tick and terminates them after a five-minute soft grace: any lull longer than five minutes liquidates warm capacity that the next wave repurchases at full boot-plus-cold-cache price. And `max_node_age: 72h` torches every machine's image and layer caches twice a week, on a schedule — a warmth tax Escalator has no concept for.

Beneath the four failures sit the structural limits: every cell under our federation runs this loop independently, so slack and drain waste multiply per cluster and failovers read as demand cliffs; the whole thing is steered by thirteen hand-tuned constants (dissected line by line in Appendix A) applied byte-identically to both node groups — thirteen places to be wrong, not one of which expresses what we actually want. None of this is misconfiguration. It is a design that honestly implements "never kill a build" from inside attempt zero's worldview, and pays for the guarantee in node-hours, start latency, and knobs. Those payments are this document's motivations, and Appendix A closes the loop by mapping every behaviour and parameter to its replacement.

Four failures, one root cause: **the scaler is reasoning about the present state of a cluster, when the problem is the future state of a workload.** Before we fix anything, we need to actually understand what this workload is.

---

## 3. Interlude: the physics of CI/CD workloads

Stop building; start measuring. What does the research and industry evidence from 2019–2026 actually say makes CI/CD different from the service and batch-analytics workloads that generic autoscalers were built for? Eight properties, each load-bearing for the design.

**P1 — Arrivals are bursty, correlated, and _predictable_.** CI demand is driven by humans pushing code and by clocks firing crons, both of which are wildly non-uniform and strongly periodic. Blacksmith, which operates a serverless CI cloud, describes the shape from production: demand is spiky, chaotic, and short-lived — a single customer's git push can require 500+ vCPUs at once, five simultaneous pushes 2,500+ — yet the _envelope_ is highly predictable: developers push during work hours, not at 2 a.m. or on holiday weekends, with the biggest global spikes when European and both US coasts' workdays overlap [4][5]. Academic evidence agrees from the other direction: builds triggered on weekdays and during daytime correlate with the long-duration load peaks [6]. Burstiness at the minute scale, near-clockwork at the day/week scale. A scaler that ignores the second fact to fight the first is fighting with one hand.

**P2 — A human is waiting, so queue latency is the product.** Unlike an analytics batch job, a CI step has a developer staring at it. The classic norm is a ten-minute build; empirical studies find real projects blow far past it — roughly 40% of studied builds exceeded 30 minutes [6] — and every minute of _queue_ time is added dead on top of run time. Blacksmith reports most CI jobs complete in roughly 5–40 minutes [4]; when the job itself is ten minutes, a two-minute queue is a 20% latency tax on a human's attention. This inverts the batch-computing mindset: **the SLO is time-to-start, not utilization.** Utilization is a means.

**P3 — Steps run to completion and are (historically) non-interruptible — and one subclass is _never_ interruptible.** Killing a build discards all its work; CI systems generally cannot resume a half-run job, which is why GitLab's autoscaler deletes interrupted instances and fails their jobs [8], and why Escalator exists at all [1]. But the class is not uniform: a pure compile-and-test step is _safe to restart_ (idempotent, merely wasteful), while a deploy step with external side effects may be unsafe to re-run at all. Today's autoscalers treat all steps as equally sacred, paying deploy-grade protection costs for test-grade jobs. That uniformity is a design choice, not a law — and (P8 will show) it's the single most expensive default in the system.

**P4 — Durations and outcomes are heavy-tailed _and individually predictable_.** The same step in the same repo runs thousands of times. Uber built its merge infrastructure on exactly this: SubmitQueue predicts whether a pending change's builds will pass with ~97% accuracy using a trained model, and later added build-_time_ prediction models to schedule speculation, cutting CI resource use by 53% and wait times by 37% while keeping mainline green [2][3][12]. If build outcome and build duration are predictable enough to bet merge order on, they are predictable enough to bet machine placement and drain order on.

**P5 — Declared resources ≠ used resources, and the real bottleneck is often I/O.** CI steps are phase-structured — clone (network), dependency install (disk), compile (CPU), test (mixed), package (disk) — so instantaneous usage whipsaws while the _reservation_ stays flat at the tier size. The first large-scale measurement of GitHub Actions workflow resource consumption (ICSE 2024) exists precisely because this gap between consumed and provisioned resources was unstudied and full of optimization headroom [7]. Meanwhile the operators who chased CI speed found the binding constraint was rarely CPU: Depot allocates up to a quarter of RAM as a ramdisk for working directories because file I/O dominates build steps, and rejected shared-metal Firecracker hosting for runners because CI's IOPS demands made shared-host I/O the bottleneck [10][13]. An autoscaler that models only CPU and memory is scaling two of the three resources that matter — and is blind to the one that actually saturates.

**P6 — Warmth is a resource: caches change everything.** A build on a machine with hot layer caches, dependency caches, and a warmed image is a different workload from the same build cold — order-of-magnitude different for cache-dominated steps [13]. Ghaleb et al. found ~40% of projects fail to use or misuse build caching at all, and that proper caching is one of the strongest levers on duration [6]. Consequence for scaling: **machines are not fungible.** "Add a node" that arrives cold is not the same capacity as the warm node you just released. Placement and provisioning must be cache-aware, or the autoscaler destroys throughput every time it cycles the fleet.

**P7 — The code is untrusted, so isolation is a hard constraint on the capacity model.** CI executes arbitrary user code, including from forks and public repos. The industry converged on hardware-virtualized, single-use sandboxes: Firecracker microVMs boot in ~125 ms with <5 MiB overhead, support 150 microVM creations per second per host, and ship per-VM I/O and network rate limiters [9]; Blacksmith boots every job into an ephemeral Firecracker microVM in under three seconds [5]; actuated built its entire CI product on one-shot microVMs [14]; Depot provisions a fresh single-tenant EC2 instance per job and never reuses it [10]. Isolation is not an add-on to the autoscaler — it _defines the unit the autoscaler manages_ (a disposable sandbox, not a long-lived node) and forbids optimizations like cross-tenant bin-packing inside a shared kernel.

**P8 — This is the keystone: the CI platform can see the future.** A generic cluster autoscaler learns about demand when a pod appears. A CI platform knows earlier, at every horizon: the _webhook_ arrives before the pipeline is parsed; the _parsed pipeline DAG_ reveals every future step of a running pipeline (step 4 will follow step 3, with declared size and image); the _cron calendar_ is literally a schedule of future demand; the _merge queue_ is a speculation tree of builds the platform itself plans to launch — Uber's planner enumerates exactly which builds it will run next and cancels ones whose success probability drops [2][3]. Weekly seasonality (P1) forecasts the envelope; these signals forecast the _impulses_. No autoscaler living inside the cluster, watching pods, can ever see any of this. **Therefore the autoscaler must not live in the cluster. It must live in the CI control plane, where the future is visible.**

That last sentence is the design. Everything else is consequences.

---

## 4. Rebuilding it, gap by gap

Return to Monday morning and fix Attempt Zero one failure at a time. Each fix will earn a principle; §5 collects them.

### 4.1 Kill the staircase: warm capacity as managed inventory

The staircase (Failure 1) exists because machine acquisition latency sits on the critical path of step start. The fix everyone in industry converged on is to take it off that path: hold a pool of _pre-provisioned, pre-warmed_ capacity and satisfy demand by **claiming**, not **booting**. Depot maintains standby pools of pre-provisioned EC2 instances per image type and assigns jobs to them, cutting runner start from ~40+ seconds to about 5 [10]; they go further with a stopped-instance trick — boot once to warm the EBS blocks and systemd state, stop, then on job arrival _mutate the instance type to match the requested size_ and start in seconds, with an automatic fallback type when the preferred one is capacity-constrained [11]. AWS's own guidance for self-hosted runners reports warm pools cutting job wait by 70–80% and recommends predictive scaling of the pool [15]. GitLab's taskscaler formalizes the same idea as `idle_count`/`idle_time` on per-job instances [8]. At the sandbox layer, Firecracker makes the claim nearly free: milliseconds-scale boots and snapshot-restorable VMs [9][5].

But a warm pool converts a latency problem into an inventory problem: warm capacity is Failure 4's thrash made permanent — paid-for idleness. Sizing it is the classic **newsvendor problem**: overstocking costs idle machine-minutes; understocking costs developer-minutes and SLO breach. You cannot solve a newsvendor problem without a demand distribution — which forces the next piece.

### 4.2 See the future: the demand ledger

We have P8's signals; wire them in. The autoscaler keeps a **demand ledger**: a time-indexed forecast of step arrivals per (size tier × architecture × class × cell), assembled from four horizons — (a) _seasonal baseline_: the weekly demand curve, learned, which alone would have pre-warmed the fleet at 08:40 on our Monday (Depot explicitly scales its standby pools on historical patterns, down in the PST evening [10]; Blacksmith's fleet economics are built on the same predictability [4]); (b) _calendar impulses_: the cron schedule is known demand, to the minute; (c) _in-flight lookahead_: parsed pipeline DAGs make the next steps of running pipelines near-certain arrivals with known sizes; (d) _leading indicators_: webhooks and merge-queue speculation plans precede pods by seconds to minutes — enough to untaint, claim, or start-from-stopped before the pod exists [2][3].

Reactive signals don't disappear — they become the _error term_. The forecast positions inventory; a fast reactive loop corrects residuals. This two-loop structure, with deliberately asymmetric response (scale up eagerly on error, release slowly and smoothly), is exactly the shape Google's Autopilot settled on for Borg after a decade of oscillation scars: learned, per-workload recommenders optimizing an explicit cost function, with limits that rise fast and decay slowly to avoid flapping [16].

### 4.3 Make machines drain together: placement is half of autoscaling

Failures 2 and 3 are both _placement_ failures that present as autoscaling failures. No scale-down policy can be efficient if the scheduler has checkerboarded one straggler onto every machine; no aggregate threshold can serve an 8x step the scheduler can't fit. So the autoscaler and placer must share a brain, and the placer gets three CI-specific rules.

First, **segregate pools by shape**: (size tier × architecture × isolation class) each get dedicated pools, killing fragmentation-starvation structurally instead of patching it with a one-node trickle [1]. Second, **pack by predicted finish time**: P4 says durations are predictable per step [3][12], so assign each machine a _drain deadline_ and place steps whose predicted completions cluster near it — long steps with long steps, short with short — so machines empty as _cohorts_ instead of bleeding out one straggler at a time. Scale-down speed stops being governed by the global duration tail and starts being governed by forecast error. Third, **drain by residual work, not age**: when releasing capacity, taint the machines with the least _predicted remaining_ step-time — never a machine that just accepted a two-hour step. (Recycling old machines for hygiene remains a constraint, not the selection key.)

### 4.4 Split the sacred from the merely-expensive: interruptibility contracts

Rule two — never kill a step — was doing enormous economic damage in Attempt Zero because it treated every step as a deploy. P3 says the class splits, so make the split a first-class, per-step **contract** with three levels:

- **PROTECTED** — deploys and side-effectful steps. Never preempted, never on spot, never migrated. Inferred by default (deployment environments, OIDC use, `deploy` semantics) and user-overridable.
- **RESTARTABLE** — idempotent build/test steps. May be killed-and-requeued under a strict, budgeted policy; eligible for spot capacity.
- **CHECKPOINTABLE** — steps whose sandbox state can be snapshotted and resumed elsewhere.

The third tier stopped being science fiction: Kubernetes container checkpointing (CRIU-based) reached beta in v1.30 [17][18], a dedicated Kubernetes Checkpoint/Restore Working Group launched in January 2026 with _interruption-aware scheduling_ and _pod migration_ as headline use cases [19], and systems like crik already demonstrate resuming pods after spot-instance shutdown [20]. For VM-isolated runners, Firecracker snapshots give the same capability at the microVM boundary [9].

This one bit per step transforms the economics. Spot/preemptible capacity — the single largest cloud discount — becomes usable for the RESTARTABLE and CHECKPOINTABLE majority, with rebalance signals triggering checkpoint-and-migrate instead of build death. Defragmentation becomes possible: the placer can _move_ checkpointable stragglers off nearly-empty machines, converting Failure 2's stranded fleet into reclaimed capacity. And PROTECTED steps get _stronger_ guarantees than before, because they're now a small, explicitly tracked minority pinned to on-demand capacity with termination protections enforced (the operational sharp edge GitLab and Escalator both document: scale-in protection on, AZ-rebalance off, or the cloud kills builds behind your back [1][8]).

### 4.5 Schedule the third resource: I/O as a first-class dimension

P5 says the saturating resource is often disk throughput/IOPS, and our own platform history agrees — moving build hosts to SSDs was among the largest single performance wins. So the capacity model carries **CPU, memory, and I/O budget** per sandbox: placement counts IOPS/throughput commitments per host; Firecracker's built-in per-VM rate limiters [9] (or blkio on containers) enforce them; RAM-disk working directories are a schedulable tier for I/O-heavy steps [13]; and disk-_pressure_ is forecast (image cache growth, artifact churn) so hosts are drained before the kubelet's disk eviction kills builds — the one killer rule two never actually stopped.

### 4.6 One brain, many cells

The platform is federated across clusters/cells for blast-radius and failover. Attempt Zero per-cell means every cell independently pays warm-inventory and drain-tail costs, and traffic failovers read as demand cliffs. Fix: the demand ledger and inventory optimizer are **global** — routing and scaling are one decision (send the wave to the cell holding warm inventory; pre-warm the failover target _before_ draining the primary) — while each cell keeps a **local reflex loop** that can serve claims and correct residuals autonomously when partitioned. Loss of the global brain must degrade to "cells hold current inventory and scale reactively," never to "builds die": the autoscaler is _statically stable_ by construction, because it holds no lifecycle hooks or leases whose expiry harms running work.

### 4.7 Two knobs, not twenty

Attempt Zero grew thresholds the way all its descendants did — Escalator alone exposes taint thresholds, removal rates, grace periods, slack percentages per node group [1] — and every knob is a place operators mis-tune. The finished system inverts the interface: per step-class, the operator sets exactly a **start-latency SLO** (e.g., p95 time-to-start ≤ 10s interactive, ≤ 5min scheduled) and a **budget posture**. The objective function is fixed — _minimize cost subject to the SLO_ — and every internal threshold is derived from the forecast distribution and those two inputs (the newsvendor fractile of §4.1 falls straight out). Autopilot's core lesson applies: encode the goal as an explicit cost function and let the controller pick the parameters, per workload, rather than hand-tuning global constants [16].

### 4.8 Prove it before Monday: the simulator

One gap remains, and it's the one that decides whether anything above survives contact with production. Everything in §4.1–4.7 is a _control system_, and control systems fail emergently: windup, oscillation, thundering herds, cascades between loops. None of these bugs live in a component — they live in the _loop_ — so no amount of unit-testing the parts finds them, and the conditions that trigger them (an AZ capacity drought, a Monday wave, a cell failover mid-burst) arrive on the world's schedule, not the test suite's. Our own worst Escalator incident is the proof: an ASG wound its desired count to 600 against roughly 100 running instances during an instance-type capacity drought, and a human reset it by hand. That was a feedback pathology, invisible to any test that didn't control both _time_ and _the world_. An autoscaler you can only test in production is an autoscaler you will debug in production.

So the last requirement is architectural, and it must be designed in, not bolted on: **the world must be swappable.** Three properties make Buildflow simulable by construction. _Every effect sits behind a port_ — cloud providers, sandbox fabric, demand ingestion, and the clock are interfaces, so a simulated implementation is a first-class peer of the real one. _Time is virtual_ — the controller consumes a Clock and the simulator advances it as a discrete-event loop, so 72 fleet-hours run in seconds of wall clock and there is no `sleep` hiding in control logic. _Runs are deterministic_ — seeded randomness and deterministic event ordering mean every failing run reduces to a seed, and every seed replays exactly. This is the discipline FoundationDB and TigerBeetle proved out for distributed databases [22][23]; an autoscaler is a smaller machine and deserves no less.

On those foundations sit three simulated planes, mirroring the three real ones:

- **SimCloud (the capacity plane)** — mock providers with scriptable physics: boot-latency distributions, insufficient-capacity windows by (instance type × AZ), partial fills, API throttling, spot reclaim warnings, phantom hosts that boot but never join, quota walls. Faults are events on a timeline, not hand-crafted mocks — and the physics are _calibrated from the flight recorder_, so the simulated cloud drifts with the real one instead of away from it.
- **SimWorkload (the demand plane)** — replayed production traces or generated demand: weekly seasonality, tenant burst models (the 3,000-step wave), cron impulses on the minute, size-tier mixes, heavy-tailed durations — plus _oracle-error injection_, because the Duration Oracle being wrong is a scenario to survive, not a bug to assume away.
- **SimCell (the environment plane)** — kwok-style fake nodes and kubelets [21] so thousands of "machines" run thousands of "steps" on a laptop with no kernels involved; multi-cell topologies for federation tests; degraded api-server modes, which our own cluster history says are not hypothetical.

Four kinds of work run on this rig. **A scenario regression suite**: named worlds encoded as permanent tests — _Monday 08:55_, _region-wide shortage degrades legibly_, _brain killed mid-wave harms nothing_, and _ICE windup_, which replays our production incident and asserts the invariants that make it impossible: outstanding orders never exceed the inventory gap, desired always equals running plus tracked in-flight, cancelled orders shrink the ask, and recovery produces no herd. **Property-based fault storms**: thousands of seeded runs with randomized fault schedules, checking the global invariants on every one — no PROTECTED step is ever harmed by a Buildflow action, the order book stays truthful, actuation churn stays inside hysteresis bands, SLO accounting matches events. **Counterfactual replay**: last month's real demand against a candidate policy or config, yielding cost and SLO deltas _before_ rollout — this is where newsvendor fractiles get tuned and where "what if we'd had this during the March incident" gets an actual answer. **Game days**: operators rehearse capacity droughts and cell failures against SimCloud instead of meeting them for the first time at 09:00. And because virtual time makes the whole suite fast, it runs in CI on every change — the autoscaler for a CI platform gets its own green build.

The honesty clause, as always: fidelity leaks. The simulator will not capture kernel-level I/O contention, every cloud API idiosyncrasy, or upstream webhook weirdness, which is why it is the _first_ gate, not the last — the promotion ladder is simulator → shadow mode against live traffic (N5) → canary cell → fleet, and the flight recorder's format doubles as the simulator's input format so record and replay stay symmetric by construction. Name the thing after what it is: a **Wind Tunnel** — synthetic weather for a machine you cannot afford to first fly in a storm.

---

## 5. The principles, named

Everything above, formalized. Each principle cites the section that earned it — none appears here that wasn't forced by a failure.

### 5.1 Functional principles

**F1 — Scale on forecast demand; react only to forecast error.** The primary input is the demand ledger (seasonality, cron calendar, DAG lookahead, webhooks, merge-queue plans), not cluster state. Pending work is the correction signal, never the only signal. _(§4.2, P1, P8)_

**F2 — The unit of capacity is a warm, isolated, single-use sandbox; machine acquisition and sandbox provisioning are separate tiers with separate clocks.** Tier 1 (hosts: fleets, ASGs, bare metal) moves in minutes and is driven by forecast; Tier 2 (sandboxes: microVMs / per-job instances) moves in milliseconds-to-seconds and serves claims. Demand is satisfied by claiming, not booting. _(§4.1, P7)_

**F3 — Warm inventory is sized as a stochastic inventory problem, per pool, per time-of-week.** Overage cost = idle capacity; underage cost = SLO breach in developer-minutes; stock to the fractile the SLO implies. _(§4.1, §4.7)_

**F4 — Placement and scaling are one decision.** Pools are segregated by (size × arch × class); steps are packed into machines by predicted finish-time cohorts against a drain deadline; drain candidates are chosen by minimum predicted residual work. _(§4.3, P4)_

**F5 — Interruptibility is a per-step contract (PROTECTED / RESTARTABLE / CHECKPOINTABLE), inferred by default and honored everywhere.** Spot eligibility, migration, defragmentation, and memory oversubscription key off this bit and only this bit. _(§4.4, P3)_

**F6 — Resource accounting is at least three-dimensional: CPU, memory, and I/O (throughput + IOPS + ephemeral disk), with enforcement at the sandbox boundary and disk-pressure treated as a forecastable drain trigger.** _(§4.5, P5)_

**F7 — Warmth is tracked and spent deliberately.** Image, layer, and dependency caches are inventory attributes of hosts and snapshots; the placer scores cache affinity; the fleet recycler amortizes re-warming cost into the drain decision. _(P6, §4.1)_

**F8 — Routing and scaling co-optimize globally; cells execute locally.** One demand ledger and inventory position across the federation; per-cell reflex loops that keep serving under partition. _(§4.6)_

### 5.2 Non-functional principles

**N1 — SLO-driven objective:** minimize cost subject to p95 time-to-start per class. Utilization is diagnostic, never a target. _(P2, §4.7)_

**N2 — Never harm running work, even by dying.** No lifecycle hooks, no leases, no force-drains; autoscaler failure freezes the fleet in place (static stability). PROTECTED steps additionally get provider-level termination protections verified continuously. _(§4.4, §4.6)_

**N3 — Stability by construction:** two-loop control (slow predictive, fast reactive), asymmetric response (fast up, slow smooth down), hysteresis bands, and token-bucket rate limits on all actuation — the industry's converged anti-thrash toolkit. _(§4.2, §4.7)_ [8][16]

**N4 — Capacity-provider failure is normal:** every pool has an ordered fallback chain across instance types, AZs, and purchase options; insufficient-capacity errors trigger fallback within the same decision, not a stall. _(§4.1)_ [11]

**N5 — Explainable and rehearsable:** every scaling decision is written to a flight-recorder ledger (inputs, forecast, chosen action, alternatives) and the whole controller runs in shadow mode against production traffic before it touches real fleets. _(§4.7)_

**N6 — Security invariants are non-negotiable capacity rules:** hardware-virtualized isolation for untrusted code, sandboxes never reused across tenants (or at all), and no scaling optimization may weaken the boundary. _(P7)_

**N7 — Fairness is explicit:** per-tenant burst credits and priority lanes (interactive > scheduled) so one tenant's 3,000-step wave consumes its own headroom, not the platform's. _(§1, P1)_

**N8 — Minimal configuration surface:** two knobs per class (SLO, budget posture); everything else derived, versioned, and auditable. _(§4.7)_

**N9 — Simulable by construction:** every effect — cloud, sandbox, demand, _time_ — sits behind a swappable port; the controller runs on virtual time with seeded determinism, so any behaviour reproduces from a seed and any policy is evaluated against recorded or synthetic worlds before it touches a fleet. Promotion is always simulator → shadow → canary → fleet. _(§4.8)_ [21][22][23]

---

## 6. The feature catalog

The machinery, named. Each feature lists the principles it serves and the closest prior art — this design's novelty is not any single feature but their unification inside the CI control plane, where the future is visible.

**1. Demand Ledger & Forecaster** _(F1, F8)_ — Time-indexed arrival forecasts per (tier × arch × class × cell) from four horizons: learned weekly seasonality, the cron calendar, in-flight pipeline-DAG lookahead, and leading indicators (webhooks, merge-queue speculation plans). Prior art in fragments: Depot's history-scaled standby pools [10]; AWS predictive-scaling guidance for runner fleets [15]; Uber's speculation planner as proof that CI systems can enumerate their own future builds [2][3].

**2. Duration & Outcome Oracle** _(F4, F5)_ — Per-(repo, step) models predicting run time and pass/fail, continuously trained on the platform's own history. Feeds cohort packing, drain selection, warm-pool sizing, and speculative cancellation. Prior art: Uber's ~97% outcome model and build-time predictors that cut CI resources 53% [2][3][12].

**3. Two-Tier Capacity Fabric** _(F2)_ — _Host Acquirer_: forecast-driven purchase of machines across fleets/ASGs/metal with RI/committed-use baselines and spot layers. _Sandbox Fabric_: per-step microVMs (Firecracker/Kata) with snapshot-restore, or per-job instances where VM density loses to I/O (Depot's finding) [9][10][13]. Claims are served in seconds; purchases happen minutes ahead.

**4. Warm Inventory Manager** _(F3, F7)_ — Newsvendor-sized standby pools per pool per time-of-week; pre-warmed images, block storage, and caches; stopped-host resume with instance-type mutation and ICE fallback as the mid-latency tier between "snapshot restore" and "cold boot" [10][11][15].

**5. Cohort Placer** _(F4, F6, F7)_ — Shape-segregated pools; drain-deadline bin-packing by predicted finish time; residual-work-minimizing drain selection; cache-affinity scoring; dedicated surge lanes for large tiers so an 8x batch never starves behind aggregate math [1].

**6. Interruptibility Contracts & Checkpoint Engine** _(F5, N2)_ — The three-level contract, inferred from step semantics and overridable; CRIU/container checkpointing and microVM snapshots for the CHECKPOINTABLE class; checkpoint-and-migrate as the universal answer to spot reclaim, defragmentation, and host retirement [9][17][18][19][20].

**7. Spot Harvester** _(F5, N4)_ — Runs RESTARTABLE/CHECKPOINTABLE steps on preemptible capacity with rebalance-signal-triggered migration and strict retry budgets; PROTECTED steps structurally excluded. Converts the interruptibility contract into the fleet's largest cost lever.

**8. I/O Governor** _(F6)_ — IOPS/throughput/ephemeral-disk as scheduled, enforced dimensions (Firecracker rate limiters, blkio); RAM-disk tiers for I/O-hot steps; disk-pressure forecasting that drains hosts before the kernel or kubelet kills a build [9][13].

**9. Deadline Shifter** _(F1, N7)_ — Scheduled pipelines carry completion windows ("nightly, done by 06:00") and are placed into demand troughs and spot-rich periods, flattening the curve the way multi-timezone customers flatten Blacksmith's [4]. Cron load stops competing with interactive load and starts subsidizing it.

**10. QoS & Fairness Lanes** _(N7)_ — Interactive/PR builds preempt scheduled work for warm inventory; per-tenant token buckets meter burst draw; priority is a property of the step, not the tenant's negotiating skill.

**11. Federated Brain, Cellular Reflexes** _(F8, N2)_ — Global co-optimization of routing + inventory; cell-local reactive loops that survive partition; failovers pre-warm the target before draining the source.

**12. Flight Recorder, Shadow Mode & Right-Sizing Feedback** _(N5, N8)_ — Every decision auditable and replayable; the controller runs in shadow against live traffic before promotion; usage telemetry flows back to users as tier recommendations ("this 4x step peaked at 2.9 GB"), closing P5's declared-vs-used gap the way Autopilot closed it for Borg limits [7][16].

**13. Wind Tunnel (Deterministic Simulator)** _(N9, N5, N3)_ — SimCloud (scriptable capacity physics: boot latencies, ICE windows, partial fills, spot reclaims, phantom hosts, quota walls, calibrated from flight-recorder data), SimWorkload (trace replay plus generative demand with Duration-Oracle error injection), and SimCell (kwok-style simulated nodes and multi-cell topologies [21]) — all behind the same ports production uses, on discrete-event virtual time with seeded determinism, so 72 fleet-hours run in seconds and every failure is a replayable seed. Hosts the scenario regression suite (including the production ICE-windup incident and its anti-windup assertions), property-based fault storms over the global invariants, counterfactual policy replays for tuning, and operator game days; runs in CI on every change. The flight recorder (feature 12) is its recording head — one format for record and replay. Prior art: kwok, which Karpenter uses as a simulated cloud provider for testing its own scaling logic [21]; deterministic simulation testing as practiced by FoundationDB and TigerBeetle [22][23]; Escalator's `dry_mode` as the humble seed of the idea [1].

---

## 7. What this design deliberately does not do

Honesty section — every abstraction leaks, and these are the known leaks.

It is **not a general-purpose cluster autoscaler**: it assumes run-to-completion units, a control plane that sees pipelines, and single-use sandboxes. Pointing it at a service workload would be malpractice; keep the default autoscaler for those node groups, exactly as Escalator recommends for its own scope [1]. It **does not oversubscribe memory for non-checkpointable steps** — an OOM-killed PROTECTED build is the one failure the design exists to prevent, so the declared-vs-used gap (P5) is closed by feedback and contracts, not by overcommit. **Forecast misses still cost latency**: a black-swan burst (a viral open-source project, a security-patch stampede) degrades to reactive behavior plus fallback chains — better than Attempt Zero, not magic. **Checkpointing is not universal**: steps holding external TCP state, exotic devices, or docker-in-docker daemons may resist CRIU-class snapshotting for a long time [17][18]; the contract system exists precisely so the design degrades per-step, not per-fleet. And the system is **materially more complex** than a threshold scaler — the flight recorder, shadow mode, the Wind Tunnel simulator, and the two-knob interface are the mitigations, but the complexity is real and must be owned by a team, not a config file.

---

## 8. The reveal

Step back from Monday morning. What did we actually build?

A demand forecaster fed by the CI system's own knowledge of its future (Uber proved CI futures are predictable and worth betting on [2][3]); a warm-inventory layer that answers in seconds (Depot and AWS proved the pool, Firecracker and Blacksmith proved the sandbox [5][9][10][15]); a placer that makes machines drain in cohorts instead of bleeding stragglers (the fix for the failure mode Escalator's taint-and-wait design documents but cannot escape [1]); an interruptibility contract that finally distinguishes a deploy from a unit test (the split GitLab's "jobs cannot resume" limitation shows the industry hasn't made [8], and the Kubernetes checkpoint/restore ecosystem now makes tractable [17][19][20]); an I/O-aware capacity model (the resource Depot's ramdisks and our own SSD history say actually binds [13]); all governed by the control discipline Google's Autopilot spent a decade learning — explicit cost functions, learned per-workload parameters, asymmetric anti-flap response [16].

Every fragment already exists somewhere in production, published between 2019 and 2026. What does not exist is their unification — because each fragment lives in a different layer: the forecaster in merge queues, the warm pool in runner vendors, the drain logic in cluster autoscalers, the checkpointing in kernel tooling. The unifying move, and the only genuinely first-principles conclusion in this document, is architectural: **the autoscaler is a feature of the CI/CD control plane, not of the cluster.** The cluster sees pods; the control plane sees the future. Put the brain where the information is, give it a per-step interruptibility contract and a two-knob objective, and the Monday-morning triangle — start fast, never kill, waste nothing — stops being pick-any-two.

---

## Appendix A: Escalator → Buildflow — behaviour and configuration mapping

This appendix is the migration Rosetta stone. A.1 maps Escalator's _behaviours_ — the mechanisms it exhibits regardless of configuration [1]. A.2 maps our _exact production configuration_, parameter by parameter. Verdicts mean: **Kept (upgraded)** — the intent survives with a better mechanism; **Transformed** — the need survives but is expressed in a different layer; **Derived** — becomes a quantity the controller computes instead of a constant an operator guesses; **Obsolete** — the structure that made it necessary no longer exists.

### A.1 Behaviour mapping

| Escalator behaviour [1]                                                        | What it exists to do             | Buildflow answer                                                                                                                                                                  | Verdict                                          |
| ------------------------------------------------------------------------------ | -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| Aggregate utilization: Σrequests / Σallocatable, max(CPU, mem), per node group | Decide scale up / down / hold    | Demand Ledger forecast vs. per-pool warm-inventory position and newsvendor target (F1, F3); demand measured at the _step_ level with predicted durations, not summed pod requests | **Obsolete**                                     |
| Scale-up delta formula (percent-decrease to dip below threshold)               | Size the correction              | Inventory gap to target; the reactive loop corrects _forecast error_ only (F3, N3)                                                                                                | **Derived**                                      |
| Untaint tainted nodes before growing the ASG                                   | Reuse warm capacity first        | Generalized into the full claim ladder: warm sandbox → stopped-host resume → cold acquisition (F2, F3). The one Escalator instinct Buildflow keeps and promotes                   | **Kept (upgraded)**                              |
| Taint → wait for non-daemonset pods to complete → delete when empty            | Never kill a build               | Retained verbatim for PROTECTED steps; CHECKPOINTABLE gets checkpoint-and-migrate, RESTARTABLE gets budgeted requeue (F5); drain _selection_ is by predicted residual work (F4)   | **Kept for one class, transformed for the rest** |
| Oldest-node-first taint and termination                                        | Fleet hygiene / rotation         | Residual-work-first selection; age demoted to a rotation constraint priced against cache re-warm cost (F4, F7)                                                                    | **Transformed**                                  |
| Scale lock during ASG resize                                                   | Prevent runaway over-scaling     | Pipelined acquisitions with in-flight accounting under token-bucket actuation limits (N3); no global lock                                                                         | **Transformed**                                  |
| Cordoned nodes excluded from calculations and never terminated                 | Preserve machines for debugging  | Quarantine state in the inventory ledger: excluded from targets, held indefinitely, flight-recorded (N5)                                                                          | **Kept (upgraded)**                              |
| Daemonsets excluded from the math; "add slack space to cover them"             | Account for per-host overhead    | Host overhead is explicit in the Tier-1 capacity model (F6); slack is never a fudge factor                                                                                        | **Transformed**                                  |
| Assumes homogeneous allocatable per group and requests on every container      | Keep the arithmetic valid        | Shape-segregated pools make homogeneity true _by construction_; step-tier contracts plus platform-modeled sidecar overhead replace per-container requests discipline (F4, F6)     | **Obsolete by structure**                        |
| AWS ASG provider only; single region; no group auto-discovery                  | Actuate capacity                 | Provider-abstracted Host Acquirer with per-pool fallback chains across instance types, AZs, and purchase options (N4)                                                             | **Transformed**                                  |
| In-cluster deployment with leader election                                     | HA of the controller             | Control-plane brain plus cellular reflex loops; brain loss degrades to frozen inventory + local reactive scaling, never harming running work (F8, N2)                             | **Transformed**                                  |
| Health-checking the newest slice of nodes                                      | Catch bad boots / bad AMIs early | Acquisition-funnel SLIs (API-accept → boot → join → warm → claimable) with per-pool circuit breakers (N4, N5)                                                                     | **Kept (upgraded)**                              |
| `dry_mode` log-only operation                                                  | Safe rollout                     | Wind Tunnel simulation for pre-live rehearsal (N9, feature 13), then shadow mode against live traffic plus a replayable flight recorder for every decision (N5)                   | **Kept (upgraded)**                              |

### A.2 Configuration mapping — our production values

Both node groups run byte-identical values; the knobs are not even tuned per shape.

| Escalator param (our value)                               | What it does today                                                                                | Buildflow equivalent                                                                                                                                                                                                                                                                | Verdict                   |
| --------------------------------------------------------- | ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------- |
| `max_node_age` (72h)                                      | Forces node rotation, oldest-first                                                                | Host retirement cohorts in the Warm Inventory Manager, with rotation priced against cache re-warm cost (F7) and stragglers vacated by checkpoint-migrate; single-use sandboxes (F2) remove most of the original hygiene motive                                                      | **Transformed**           |
| `soft_delete_grace_period` (5m)                           | Holds a tainted node 5m so a rebound can untaint it                                               | A forecast-conditional hold: drained hosts return to warm inventory or terminate based on the Demand Ledger's next-wave prediction, not a timer                                                                                                                                     | **Derived**               |
| `hard_delete_grace_period` (720m)                         | Force-deletes a tainted node _even with pods on it_ after 12h                                     | Split in two: the kill path is removed for real steps (N2 — step timeouts already bound residual work); stuck or zombie work goes to a workload-layer reaper (steps/namespaces), not a node axe                                                                                     | **Split & replaced**      |
| `taint_upper/lower_capacity_threshold` (70% / 50%)        | Utilization bands: slow taint below 70%, fast below 50%                                           | Nothing scales down on utilization; scale-down is actual inventory vs. newsvendor target per pool per time-of-week (F3). Hysteresis lives in the reactive corrector with derived bands (N3)                                                                                         | **Obsolete**              |
| `scale_up_threshold_percent` (90%)                        | Scale up when aggregate requests/capacity exceeds 90%                                             | Replaced by Demand Ledger + warm inventory position (F1, F3); the reactive loop is keyed on the time-to-start SLO, never utilization (N1)                                                                                                                                           | **Obsolete**              |
| `scale_up_cool_down_period` (2m)                          | Cooldown / scale lock between scale-up rounds                                                     | Token-bucket actuation limits (N3) on pipelined Tier-1 purchases; Tier-2 sandbox claims are milliseconds and have no cooldown concept                                                                                                                                               | **Transformed**           |
| `slow/fast_node_removal_rate` (3 / 10)                    | Nodes tainted per tick in each utilization band                                                   | Drain rate is a dynamic control output bounded by the token bucket; selection is by minimum predicted residual work (F4); cohort packing makes drains batch naturally                                                                                                               | **Transformed**           |
| `health_check_newest_nodes_percent` (50%)                 | Judges fleet health from recently launched nodes                                                  | Acquisition-funnel SLIs with circuit breakers and fallback (N4, N5) — same intent, promoted from a sampling heuristic to a tracked funnel                                                                                                                                           | **Kept (upgraded)**       |
| `unhealthy_node_grace_period / max_unhealthy` (20m / 50%) | Grace before acting on unhealthy nodes; halt threshold                                            | Continuous provider-vs-cluster ledger reconciliation kills phantom capacity; mass-unhealthy trips a freeze, and freezing never harms running work (N2)                                                                                                                              | **Kept (upgraded)**       |
| `exclude_tainted_node_pods` (true)                        | Keeps draining pods out of the demand math so finishing work doesn't trigger replacement capacity | Dissolves: demand is step-level with predicted completions (Duration Oracle), so "should this pod count?" is not a question the model can ask                                                                                                                                       | **Obsolete**              |
| `dry_mode` (false)                                        | Log-only mode                                                                                     | Wind Tunnel simulator (feature 13) + shadow mode + flight recorder (N5): the promotion ladder replaces the boolean                                                                                                                                                                  | **Kept (upgraded)**       |
| `scale_on_starve` (false)                                 | (When enabled) adds min. one node per tick if an unschedulable pod exists                         | Solved structurally: shape-segregated pools with surge lanes (F4, feature 5) mean an 8x step competes only in an 8x pool sized to 8x demand, and any step pending past its SLO is itself a first-class error signal (N1). Nothing can starve silently, so there is nothing to patch | **Obsolete by structure** |

### A.3 What the values reveal — and where they go

The headline pathologies of these values — 10% static slack from the 90% threshold, starvation unmitigated with `scale_on_starve` off, the 50%-band/10-per-tick/5-minute-grace thrash engine, and the 72h cache torch — are dissected in §2.1 as this document's motivations. Three quieter observations complete the picture.

First, `hard_delete_grace_period: 720m` is a kill switch that only _happens_ to be safe: 12h exceeds our 8h maximum step duration, so in practice it only ever reaps zombies — a workload-layer job being done with a node-layer axe, one config change away from killing legitimate 8h builds. Buildflow removes the kill path outright (N2) and hands zombie-reaping to the step and namespace lifecycle where it belongs. Second, the health parameters are the most defensible values in the table — the _intent_ (catch bad boots, halt on mass failure) is exactly right — which is why they map to upgraded features rather than obituaries. Third, and most telling: identical values across both node groups means the tuning burden already exceeded the tuning done. Thirteen constants, tuned zero-point-five times, is the strongest argument in this document for N8: the operator-facing surface must collapse to a per-class time-to-start SLO and a budget posture, with every quantity in this table either derived from those two or gone.

Read column four top to bottom and the migration checklist writes itself: three behaviours kept and upgraded, one kept for the PROTECTED class, five transformed into other layers, two derived, and the rest obsolete — because the structure that made them necessary no longer exists.

---

## 9. Sources

**Research papers & academic**

[2] Ananthanarayanan et al., _Keeping Master Green at Scale_ (Uber SubmitQueue), EuroSys 2019. https://dl.acm.org/doi/10.1145/3302424.3303970

[6] Ghaleb, da Costa, Zou, _An Empirical Study of the Long Duration of Continuous Integration Builds_, Empirical Software Engineering (ICSE 2020 journal-first). https://link.springer.com/article/10.1007/s10664-019-09695-9

[7] _Resource Usage and Optimization Opportunities in Workflows of GitHub Actions_, ICSE 2024. https://software-lab.org/publications/icse2024_workflows.pdf

[12] Juloori, Lin, et al., _CI at Scale: Lean, Green, and Fast_ (SubmitQueue enhancements), 2025. https://arxiv.org/pdf/2501.03440

[16] Rzadca et al., _Autopilot: Workload Autoscaling at Google_, EuroSys 2020. https://dl.acm.org/doi/10.1145/3342195.3387524

**Engineering blogs & production systems**

[1] Atlassian Escalator — design docs: algorithm & calculations, scale process, AWS deployment gotchas. https://github.com/atlassian/escalator

[3] Uber Engineering, _Bypassing Large Diffs in SubmitQueue_ (2023) and _Slashing CI Costs at Uber_ (2025). https://www.uber.com/blog/bypassing-large-diffs-in-submitqueue/ · https://www.uber.com/en-BR/blog/slashing-ci-costs-at-uber/

[4] Blacksmith, _The Economics of Operating a CI Cloud_ — CI workload shape from production. https://www.blacksmith.sh/blog/the-economics-of-operating-a-ci-cloud

[5] Blacksmith docs, _Runners Overview_ — sub-3s Firecracker job starts, dedicated capacity. https://docs.blacksmith.sh/blacksmith-runners/overview

[8] GitLab Runner docs — instance group autoscaler (taskscaler/fleeting), advanced configuration (idle pools, scale throttle, non-resumable jobs, ASG process warnings). https://docs.gitlab.com/runner/runner_autoscale/gitlab-runner-autoscaler/ · https://docs.gitlab.com/runner/configuration/advanced-configuration/

[9] Firecracker — microVM specs (~125 ms boot, <5 MiB overhead, 150 VMs/s/host, per-VM rate limiters); see also Agache et al., NSDI 2020. https://firecracker-microvm.github.io/

[10] Depot, _How We Launch GitHub Actions Runners in 5 Seconds_ (2025). https://depot.dev/blog/github-actions-breaking-five-second-barrier

[11] Depot, _Making EC2 Boot Time 8x Faster_ (2025). https://depot.dev/blog/faster-ec2-boot-time

[13] Depot docs & engineering notes — RAM-disk working directories, per-job single-tenant instances, cache orchestration. https://depot.dev/docs/github-actions/overview

[14] Alex Ellis, _Blazing Fast CI with MicroVMs_ (actuated), 2022. https://blog.alexellis.io/blazing-fast-ci-with-microvms/

[15] AWS DevOps Blog, _Best Practices Working with Self-Hosted GitHub Action Runners at Scale on AWS_. https://aws.amazon.com/blogs/devops/best-practices-working-with-self-hosted-github-action-runners-at-scale-on-aws/

**Checkpoint/restore ecosystem**

[17] Kubernetes Blog, _Forensic Container Checkpointing_ (alpha, 2022; CRIU-based). https://kubernetes.io/blog/2022/12/05/forensic-container-checkpointing-alpha/

[18] CRIU project, _Kubernetes_ — checkpointing beta in Kubernetes v1.30, restore via OCI checkpoint images. https://criu.org/Kubernetes

[19] Kubernetes Contributors, _Announcing the Checkpoint/Restore Working Group_ (Jan 2026) — interruption-aware scheduling and pod migration as target use cases. https://www.kubernetes.dev/blog/2026/01/21/introducing-checkpoint-restore-wg/

[20] qawolf/crik — _Resume Pods After Spot Instance Shut Down_, KubeCon EU 2024. https://github.com/qawolf/crik

**Simulation & testing**

[21] kwok — Kubernetes WithOut Kubelet: simulate thousands of nodes and pods without kernels; used by Karpenter as a simulated cloud provider for testing scaling logic. https://kwok.sigs.k8s.io/

[22] FoundationDB, _Simulation and Testing_ — the canonical deterministic simulation testing methodology. https://apple.github.io/foundationdb/testing.html

[23] TigerBeetle — deterministic simulation testing (the VOPR) in production database development. https://github.com/tigerbeetle/tigerbeetle
