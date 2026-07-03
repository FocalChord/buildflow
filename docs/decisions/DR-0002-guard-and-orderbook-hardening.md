# DR-0002: Guard and order-book hardening after adversarial review

## Context
Per goal.md §2.2, the N2 guard and order book received a mandatory
fresh-context adversarial review before being called done. Verdict: REJECT,
two blockers, seven majors/minors. All were real.

## Findings and resolutions

**A1 (blocker) — replayable receipts.** Receipts were valid forever and
copyable; a receipt retained across a retry backoff could terminate a host
that had since received a PROTECTED step. Fixed structurally: receipts now
hold pointer state shared by all copies, expire `ReceiptTTL` (30s) after
redemption, and are consumed by `contracts.Spend` — one receipt, one
provider call, ever.

**B1 (blocker) — nondeterministic recorder bytes.** `orderbook.Tick`
recorded expirations during map iteration; two same-seed runs could hash
differently (I6). Fixed: collect → sort by placement seq → then mutate and
record. Regression test double-runs six simultaneous expirations and
compares recorder hashes.

**Majors.** A2: preemption budget now reserved at mint (outstanding tickets
count against it) and re-checked at redemption. A3: redemption fails closed
— unknown host or unplaced step is a denial, never an approval. A4: mint
reads the step's contract from the placement view; the caller's step value
is an identifier only. B2: `HostGone` releases the live-capacity credit so
stop/resume hosts re-adopt truthfully, while order-fill dedup stays
permanent. B3: `Place` returns a copy, not a live pointer into the book.
B4: host dedup is global across pools (`HostID` is globally unique).

**Minors.** Unknown contract values are treated as PROTECTED (fail closed);
expired tickets are swept and their reservations released; invalid-ticket
redemptions are flight-recorded as denials; the guard sorts PlacementView
results defensively; inference signals extended (rollback/apply/upgrade/
push/ship/upload); order sorting compares `Seq`, not zero-padded ID
strings; read-only book accessors no longer allocate pool state.

## Consequences
- Destructive provider ports must call `contracts.Spend` immediately before
  acting; a failed provider call requires a fresh authorize→redeem cycle.
  This is deliberate: retries must re-consult the world.
- The guard's budget reservation assumes the single-threaded control loop;
  it is not a cross-process semaphore.
