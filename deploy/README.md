# Deploying Buildflow

Two ready-to-adapt deployments, both built on the same image
(`ghcr.io/focalchord/buildflow`):

- **`shadow/`** — the safe first step (design N5): the full brain watches
  your cluster and your incumbent autoscaler's fleet, decides everything,
  records what it *would* do, and mutates **nothing**. RBAC is
  list/watch-only, no cloud credentials are mounted, and the code enforces
  the same guarantee structurally.
- **`live/`** — the acting control plane for a Buildflow-owned node group:
  ingest API for step arrivals, pod-pinning placement, drain taints, and
  an AWS provider (bring identity via IRSA or your platform's equivalent).

Both are plain Kustomize:

```sh
kubectl apply -k deploy/shadow   # or deploy/live
```

Edit the ConfigMap in each directory first — the config *is* the operator
interface (two knobs per class; see docs/runbook.md). Everything here uses
only free infrastructure: public GitHub repo, GitHub Actions CI, ghcr.io
images.

## Topology notes (why these look unlike a typical autoscaler deploy)

- **One replica, `Recreate`, no leader election.** A dead brain freezes
  the fleet and harms nothing (N2 static stability): running steps
  finish, nothing is terminated, and restart reconciles from the flight
  recorder plus the live world. Fast rescheduling beats an election.
- **A small PVC, no database.** The append-only flight recorder is the
  only durable state; the cluster and cloud APIs are the source of truth
  for what exists.
- **Run it on an infra/system node group**, never on the node group being
  scaled (or observed).
- `readyz` reports control-loop staleness; a not-ready brain means
  "frozen, builds safe" — alert, don't panic.

## Shadow → live migration

Run shadow against the whole cluster; read `buildflow shadow analyze`
(drain churn vs the incumbent, capacity posture, time-to-start). Then
carve **one** node group into a Buildflow-owned pool with `live/` while
the incumbent keeps the rest — they coexist as long as no node group has
two owners. Widen pool by pool as evidence accumulates.
