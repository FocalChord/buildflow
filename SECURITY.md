# Security Policy

## Supported versions

| Version | Supported |
| ------- | --------- |
| 1.x     | ✅        |

## Reporting a vulnerability

Email **security@buildflow.dev** (or use GitHub private vulnerability
reporting on this repository). Please include reproduction steps and,
where relevant, a flight-recorder excerpt or scenario seed.

- Acknowledgment within 72 hours.
- Assessment and remediation plan within 14 days for confirmed issues.
- Coordinated disclosure: we will credit reporters unless anonymity is
  requested, and we ask for a 90-day disclosure window.

## Scope notes

Buildflow schedules **untrusted CI code** onto single-use sandboxes; its
own security posture assumes N6 (design-doc §5.2): hardware-virtualized
isolation, no sandbox reuse, and no scaling optimization that weakens the
boundary. Reports demonstrating that any Buildflow decision path could
weaken sandbox isolation, terminate PROTECTED work (N2/I1), or accept
forged termination receipts are treated as critical.

Supply-chain: releases are built with a pinned Go toolchain, `-trimpath`,
and published SHA-256 checksums; dependencies are vulnerability-scanned in
CI (`govulncheck`).
