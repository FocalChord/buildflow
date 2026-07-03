# DR-0004: Dependency choices and rejections

## Context
goal.md §6: right tool for the job, no whitelist, no reflexes; non-obvious
choices and notable rejections get recorded. The obvious picks (aws-sdk-go-v2,
client-go, cobra, prometheus/client_golang, pgregory.net/rapid) need no
ceremony; the rest are argued here.

## Choices

**robfig/cron/v3 (cron spec parsing).** Needed only for `Schedule.Next`
computation — no goroutines, no scheduler. It is the de-facto standard,
API-frozen for years, and its staleness is a feature for a parser: cron
syntax does not change. Rejected: hand-rolling a 5-field parser (subtle
DST/step-value edge cases the library already survived).

**sigs.k8s.io/yaml (config/scenario parsing).** YAML-via-JSON-tags keeps
one set of struct tags valid for the recorder (JSON) and configs (YAML),
and `UnmarshalStrict` gives unknown-field rejection (N8: a typo'd knob
must fail loudly). client-go already brings it transitively. Rejected:
goccy/go-yaml (second tag dialect for no gain), gopkg.in/yaml.v3
(unmaintained upstream).

**pgregory.net/rapid (property tests).** Modern shrinking, stdlib-style
API, actively maintained. Rejected: gopter (heavier API, dormant).

**Hand-rolled fake AWS server** instead of LocalStack/moto: LocalStack
needs Docker (goal E2E-B forbids it) and is a huge moving dependency for
the ~14 Query-protocol actions Buildflow uses. The in-repo fake is ~1k
lines, wire-verified against the real SDK serializers, and gives
*scriptable* fault physics (ICE windows, partial fills, throttles, spot
reclaim) that LocalStack does not model. This is the same record/replay
philosophy as the Wind Tunnel: own the physics.

**kwok (kwokctl, runtime binary)** for the cell integration gate: a real
kube-apiserver + etcd with simulated kubelets, no Docker, exactly the
client-go paths production uses (informers, taints, node lifecycle).
Rejected: envtest (no node lifecycle simulation — kwok heartbeats nodes
and advances pod phases), kind (Docker), minikube (VM weight).

**No ML frameworks.** The v1 oracles are statistical by design (goal §4);
pulling in an ML runtime for percentile arithmetic would be malpractice.

## Consequences
- The fake AWS server's surface must grow with the provider's; contract
  tests enforce that they move together.
- robfig/cron pins us to 5-field specs; extending to seconds-resolution
  crons would need a parser swap behind `ledger.RegisterCron`.
