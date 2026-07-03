# DR-0003: Process topology for E2E-B and v1 deployments

## Context
goal.md E2E-B: "real binaries run as separate processes against a real
Kubernetes API via kwok plus a fake AWS HTTP server". The N2 guard issues
in-memory, single-spend receipts; destructive provider/cell calls must
spend them at the call boundary. Serializing receipts across an RPC would
turn a structural guarantee back into a convention.

## Options
1. Brain and cell agents as separate binaries with an RPC carrying
   receipt-authorized commands.
2. One brain process hosting cell adapters in-process (client-go against
   each cell's kube API); fake AWS, kube-apiserver, and the world
   simulator as the other processes.

## Choice
Option 2. The processes in E2E-B are: `buildflow fakeaws` (provider),
kwokctl's real kube-apiserver + etcd, `buildflow worldsim` (boot/join and
run-to-completion physics: fake-AWS instances become kwok Nodes; pods
complete per the trace's true durations), and `buildflow brain` (control
plane with the in-process Kubernetes cell adapter, ingest HTTP API, flight
recorder, metrics).

- N2 receipts stay process-local: authorize → redeem → spend all happen
  around the actual client-go/AWS SDK call.
- The IPC boundaries exercised are the real ones production has: the cloud
  API (HTTP) and the Kubernetes API (HTTP), via genuine SDK/client-go
  paths — informers, taints, node lifecycle.
- Multi-process cell agents (brain → cell RPC) are roadmap; the CellPort
  interface is the seam a future RPC adapter implements, and the guard
  would then move its spend boundary into the cell process.

## Consequences
- A cell partition is modeled as informer disconnect, not process death.
- The brain binary needs kubeconfig access to every cell's API server.
