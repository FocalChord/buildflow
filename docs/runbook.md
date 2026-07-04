# Buildflow operator runbook

How to run, watch, and reason about a live brain. The design rationale
lives in [design-doc.md](../design-doc.md); this document is for 09:00 on
a Monday.

## Configuration

Two knobs per step class — that is the whole tuning surface (N8):

```yaml
version: 1
cells: [{name: cell-a, weight: 1}]
classes:
  interactive: {slo_p95_time_to_start: "10s", posture: aggressive}
  scheduled:   {slo_p95_time_to_start: "5m",  posture: balanced}
pools:
  - tier: 4            # 1|2|4|8 (memory tier)
    arch: arm64        # amd64|arm64
    lane: ondemand     # ondemand|spot (PROTECTED never routes to spot)
    slots_per_host: 4
    max_host_age: "72h"   # rotation, cohort-paced — optional
    fallback:             # ordered rungs, tried within one decision (N4)
      - {instance_type: m7g.4xlarge, zone: us-east-1a}
      - {instance_type: m7g.4xlarge, zone: us-east-1b}
tenancy: {burst_credits: 2000, refill_per_minute: 400}
```

Everything else — newsvendor fractiles, hysteresis bands, shrink holds,
order deadlines, launch buckets, breaker thresholds — is derived from
those knobs (see `config.Derive`) and recorded in the flight ledger, so a
run's actual parameters are always auditable. Validation reports every
problem at once with the action that fixes it; unknown fields are errors.

**Posture cheat sheet:** `frugal` stocks to the 60th percentile of
lead-time demand, `balanced` to the 80th, `aggressive` to the 95th. Raise
posture when p95 time-to-start hugs the SLO; lower it when idle
host-hours hurt and the SLO has headroom.

## Running

```sh
buildflow brain --config buildflow.yaml \
  --cell cell-a=/etc/buildflow/cell-a.kubeconfig \
  --cloud aws \
  --recorder /var/lib/buildflow/flight.jsonl \
  --ingest 127.0.0.1:7070 --ops 127.0.0.1:9090 --tick 2s
```

- Steps arrive as `POST /v1/steps` (JSON `core.Step`; omit `contract` to
  let inference classify by step semantics — deploy-shaped names,
  deployment environments, and OIDC use infer PROTECTED).
- `GET /v1/report` returns the live run report (p95s, cost proxy, audit).
- The flight recorder appends every decision to `flight.jsonl`
  (`buildflow.flight/v1`, see [compatibility.md](compatibility.md)).
- On SIGTERM the brain **freezes**: it stops deciding, flushes the
  recorder, writes its report, and exits. It never drains or terminates
  anything on the way out (N2). Restart resumes by reconciling the
  recorder against the provider and cells (I5).

## Metrics that matter

| Metric | Meaning | Act when |
| --- | --- | --- |
| `buildflow_time_to_start_p95_seconds{class}` | THE objective (N1) | Sustained above the class SLO → check breakers/ICE first, then posture |
| `buildflow_pending_steps{pool}` | Reactive error term | Grows while p95 holds → capacity is coming; grows while orders fail → read breaker records |
| `buildflow_hosts_running{pool}` vs `buildflow_hosts_target{pool}` | Inventory position vs newsvendor target | Persistent gap → provider trouble (ICE/quota/throttle) |
| `buildflow_orders_outstanding{pool}` | Live ask; always ≤ target − running (I2) | Never exceeds the gap. If it does, that is an invariant breach: capture the recorder file and stop trusting the process |
| `buildflow_host_hours_total` | Cost proxy | Trend against demand; step change without demand change → check rotation and disposition records |
| `buildflow_open_steps` | Tracked steps | Monotonic growth with idle fleet → state leak (file a bug with the recorder) |
| `buildflow_tick_duration_seconds` | Control-loop latency | p99 approaching the tick interval → scale-stress territory, raise `--tick` and file a bug |

## Failure modes

**Brain died: fleet frozen, builds safe.** The brain holds no leases and
no lifecycle hooks; nothing expires when it dies (N2 static stability).
Running steps keep running to completion; warm hosts stay warm; nothing
is terminated. What stops: new placements, scaling decisions, drains.
`readyz` on the ops port reports the staleness. Action: restart the
process. It reconciles from the flight recorder plus the live world and
resubmits acknowledged-but-unstarted steps. Escalate only if `readyz`
stays unready after restart.

**One AZ/type hits zero capacity (ICE).** Orders fail, the rung's breaker
opens, the fallback chain answers within the same decision (N4). Stalled
orders die at their deadline — the ask never accumulates (the windup
incident is structurally impossible, I2). You will see `order.failed` and
`breaker.state` records and a p95 wobble bounded by the fallback depth.
Action: none required; consider adding rungs if the chain exhausts.

**Region-wide shortage, all rungs open.** Legible degradation: deferrable
scheduled work parks (deadline shifter), interactive queues, PROTECTED
work already running is untouched, and the ledger attributes every
failure. Recovery is paced by the token bucket — no thundering herd.

**Spot reclaim storm.** RESTARTABLE steps requeue within their budget
(2 requeues); PROTECTED is never on spot by construction. Watch
`step.state` records with `requeued`; steps that exhaust budget surface
as `failed` for the platform to re-run.

**Mass unhealthy / phantom hosts.** Hosts that boot but never join are
reported lost after a timeout and replaced through the normal order path;
the funnel is visible in the recorder (`order.placed` → `order.fill` →
host join). No health-based termination is ever taken against a host
running steps.

**Config rollout mistake.** Validation refuses the file with actionable
errors before the brain starts; a running brain is never reconfigured in
place — restart with the new file (freeze-and-resume is safe by N2).

## Auditing a decision

Every scaling decision, order transition, guard denial, drain choice, and
SLO sample is one JSONL record. To answer "why did the fleet grow at
09:02":

```sh
grep decision.scale flight.jsonl | grep '09:02' | jq .payload
```

shows the forecast mean/std, busy slots, pending error term, and the
resulting target for each pool at that instant. Guard refusals
(`guard.denial`) are decisions too — a denial is I1 working, not an error.

## Game days

Rehearse against the Wind Tunnel, not production (§4.8):

```sh
./bin/buildflow sim run --scenario region_shortage_degrade
./bin/buildflow sim run --scenario brain_kill_midwave
```

Every scenario is data (`scenarios/*.yaml`); copy one, script your own
weather (ICE windows, throttles, reclaim storms, phantom rates), and run
it with your production config pasted in.

## Shadow mode: evaluating Buildflow against an incumbent

Before Buildflow touches your fleet, run it in shadow (N5): it watches the
same cluster your incumbent autoscaler (e.g. Escalator) manages, ingests
the same demand, makes every decision — and records what it *would* have
done instead of doing it. Zero API mutations, ever: the Kubernetes client
is only used for list/watch, and every provider call is a recorded intent.

```yaml
# shadow section added to a normal config; pools describe what Buildflow
# WOULD run, node_groups map the incumbent's fleet into those pools.
shadow:
  namespaces: ["00000000-0000-1000-8000-000000000000"]  # where step pods live
  step_name_label: "pipeline.atlassian.com/stepName"     # feeds contract inference
  incumbent_taint_key: "atlassian.com/escalator"         # observed for comparison
  tier_memory_base: "4Gi"                                # 1x = ≤4Gi, 2x ≤8Gi, ...
  node_groups:
    - selector: "customer=kata"
      tier: 4
      arch: amd64
      lane: ondemand
      asg: "f7qt-kata-cicd-awsmp"   # informational, shows up in reports
```

```sh
buildflow shadow run --config buildflow.yaml \
  --kubeconfig $KUBECONFIG \
  --recorder shadow-flight.jsonl --duration 24h
buildflow shadow analyze --recorder shadow-flight.jsonl --json shadow.json
```

The analysis compares, from one ledger:

- **Drain churn** per node — Buildflow's would-be taints/untaints against
  the incumbent's actual ones (the classic failure this catches: a node
  tainted and untainted 14 times in a shift; Buildflow's hysteresis holds
  position through lulls shorter than the shrink hold, N3).
- **Capacity posture** — Buildflow's newsvendor target vs the real fleet
  size at every decision tick (sustained negative delta = the incumbent
  over-provisions; sustained positive = it under-provisions against the SLO).
- **Time-to-start** — real pod creation→start under the incumbent vs
  Buildflow's shadow placement latency. Shadow placements actuate
  instantly on capacity it considers warm, so compare shapes and tails,
  not absolutes.

Honest limits: shadow orders never fill, so acquisition-funnel behavior
(boot latencies, ICE fallbacks) is not exercised — that is what the Wind
Tunnel and the canary rung are for; and `slots_per_host` should reflect
how many steps the incumbent actually packs per node, or placement-side
comparisons skew.
