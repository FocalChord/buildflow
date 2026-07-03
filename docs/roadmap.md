# Roadmap

v1.0.0 draws deliberate boundaries (goal §4: production-grade or out —
nothing in between). Each boundary below is a clean, principled
degradation today and a feature seam tomorrow.

## Checkpoint engine (design §4.4, feature 6)
**v1 behavior:** contract *enforcement* is fully real — CHECKPOINTABLE is
accepted, tracked, and degrades to RESTARTABLE exactly as design §4.4
permits (`contracts.Capabilities{Checkpoint: false}`); the degradation is
tested behavior (`TestCapabilitiesEffective`, guard fuzz). PROTECTED never
degrades.
**Later:** a CRIU/microVM-snapshot engine flips `Capabilities.Checkpoint`;
checkpoint-and-migrate then answers spot reclaim, defragmentation, and
host retirement for the CHECKPOINTABLE class. The guard, placer, and spot
harvester already branch on the effective contract, so the engine slots in
without touching policy code.

## Learned oracles and forecasting (design feature 1–2)
**v1 behavior:** statistical implementations — weekly seasonal EWMA with
variance, cron calendar, DAG-lookahead impulses, per-key empirical
duration percentiles with tier priors. These are legitimate production
components, not stubs.
**Later:** learned models (Uber-style outcome prediction, gradient-boosted
duration models) behind the existing `oracle.Predictor` interface and the
ledger's forecast surface. The Wind Tunnel's counterfactual replay is the
evaluation harness for candidate models.

## Federation (design §4.6, feature 11)
**v1 behavior:** multi-cell routing by operator-set weights with
capacity-aware failover (cell_failover scenario); one global brain, cells
execute locally; brain loss freezes inventory without harming work.
**Later:** a global optimizer that co-optimizes routing and inventory
jointly (send the wave to the cell holding warm inventory), plus
brain-per-region with a coordination layer. `Brain.SetCellWeight` is the
current seam.

## Providers (design feature 3)
**v1 behavior:** AWS (fleet launch, receipt-gated terminate/stop,
stop/start warm resume with type mutation, ASG scale-in protection, spot
reclaim). The provider port (`controller.CloudPort`) is the extension
point; the fake server pattern is the contract-test template.
**Later:** GCP MIGs, Azure VMSS, bare-metal pools.

## Multi-process cell agents (DR-0003)
**v1 behavior:** cell adapters run in the brain process so N2 receipts
stay structural (spend at the real call site).
**Later:** a cell-agent RPC where the guard's spend boundary moves into
the cell process, enabling brain-per-region topologies.

## Other candidates
- I/O-pressure *forecasting* (F6 is enforced in the capacity model and
  resource requests; predictive disk-pressure drains are not in v1).
- Right-sizing feedback to users ("this 4x step peaked at 2.9 GB",
  feature 12's second half).
- Merge-queue speculation ingestion (the ledger accepts impulses today;
  a first-class merge-queue adapter is not written).
- Shadow-mode runner against live traffic (the flight recorder and replay
  format exist; the traffic tee does not).
