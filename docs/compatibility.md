# Compatibility policy

Buildflow follows [SemVer 2.0.0](https://semver.org). The versioned,
stable surfaces are:

1. **Operator configuration** (`version: 1` YAML, the two-knob interface).
   - Patch/minor releases may *add* optional fields; existing configs keep
     working and keep meaning the same thing.
   - Removing or re-interpreting a field is a major version bump.
   - Unknown fields are rejected at load time by design; a config written
     for a newer minor release may therefore fail on an older binary —
     downgrade compatibility is not promised.
2. **Flight-recorder schema** (`buildflow.flight/v1`).
   - The record envelope (`v`, `seq`, `ts`, `kind`, `payload`) is frozen
     within a major schema version.
   - New record *kinds* and new payload fields may appear in minor
     releases; readers must ignore unknown kinds and unknown fields.
   - Any change that alters the meaning of existing kinds/fields bumps
     the schema to `buildflow.flight/v2` and the release to 2.0.0.
3. **CLI**: documented commands and flags. Additive changes are minor;
   renames/removals are major (with a deprecation cycle of at least one
   minor release).
4. **Prometheus metric names and label sets** documented in the runbook:
   renames/removals are major.

**Not** covered by SemVer: Go package APIs under `internal/` (no public Go
API in v1 — see docs/decisions/DR-0001), the fake AWS server's admin
surface, scenario YAML for the in-repo suite, and exact log message text.

Determinism note: byte-identical recorder output is guaranteed for the
same seed *within one binary version*. Across releases, decision changes
are expected — that is what counterfactual replay is for.
