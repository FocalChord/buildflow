# DR-0005: Determinism machinery hardening after adversarial review

## Context
The third mandatory adversarial review area (after the order book and N2
guard, DR-0002): the I6 claim that the same seed produces byte-identical
flight-recorder output, enforced by double-run hash comparison. Verdict:
REJECT — one blocker, one major (already fixed preemptively), two minors.

## Findings and resolutions

**F1 (blocker) — fuzz seeds skipped the I6 check.** `FuzzFaultStorm` ran
each input once, so a nondeterminism living only in fault paths (phantom
draws, reclaim permutations, partial-fill interleavings) would have passed
the whole suite forever, contradicting goal §5's "checked on every
scenario and every fuzz seed". Fixed: the fuzz body now runs `RunTwice`,
so every fuzz input pays the double-run and the hash comparison.

**F2 (major) — float sums over a map.** `Brain.applyTarget`/`dispose`
summed forecast means by iterating `cfg.Classes` (a map). Byte-identity
held only because config validation caps classes at two and two-term IEEE
addition is commutative — an undocumented cross-package accident, not
determinism by construction. Fixed (commit "deterministic class ordering"):
classes iterate in sorted order.

**F3 (minor) — audit error text was map-ordered.** With several corrupt
orders, which ID the I2 audit named (and recorded in the breach payload)
depended on map iteration. Fixed: audit scans orders by placement Seq.

**F4 (minor) — RunTwice dropped run 2's violations.** Now surfaced as
"second run only:" violations — divergent state with equal hashes would
still be caught.

## What held under attack (recorded for posterity)
Engine (time, seq) total order incl. nested same-instant events; zero wall
clock in the hashed path (Result.WallTime is outside the hash); the Wind
Tunnel is single-goroutine end to end (the only `go` statements in
internal/ serve cmd daemons); RNG stream discipline (all draws in
event/call order, mix keys sorted, reclaim permutes a sorted host list);
the brain-restart path (all snapshots and registrations sorted or
order-immaterial); recorder hash accrual per record independent of
buffering; JSON map payloads key-sorted by encoding/json.

## Consequences
- The fuzz budget costs 2× per input; accepted — I6 without fuzz coverage
  was a false claim.
- Any future recorded payload that aggregates floats must iterate sorted
  keys; CONTRIBUTING.md already demands it, the review proves why.
