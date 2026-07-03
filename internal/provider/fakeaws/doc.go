// Package fakeaws is an in-process, HTTP-speaking simulator of the slice of
// the AWS EC2 and Auto Scaling APIs that Buildflow's AWS provider drives:
// fleet launches, instance lifecycle, tagging, and Auto Scaling group
// capacity management, including the fault modes that matter operationally
// (InsufficientCapacityError windup, throttling, spot reclamation).
//
// # Why this exists
//
// goal.md's hard rules require that no default build or test path need real
// cloud credentials, and design-doc.md's E2E-B scenario needs a live-local
// system test that exercises Buildflow's provider code against something
// that behaves like AWS over the wire — not a Go interface mock, but the
// actual HTTP/XML protocol the aws-sdk-go-v2 clients speak. This package is
// that "something": a clean, dependency-light library with no main() and no
// CLI wiring, importable by (a) the SDK-driven contract tests in this
// package, (b) a future live-local E2E harness, and (c) a future CLI
// subcommand that mounts it for manual poking.
//
// It speaks two AWS query-family wire protocols precisely: EC2's ec2query
// (flat request fields, unwrapped response bodies, "item"-wrapped lists) and
// Auto Scaling's awsQuery (".member."-indexed request lists, "*Result"-
// wrapped response bodies, "member"-wrapped lists). Both POST form-encoded
// bodies with an Action field to "/"; this server routes on that Action
// value, not on URL path.
//
// # Time source note (this is NOT a virtual-clock violation)
//
// Buildflow's own control loops never call time.Now or time.Sleep directly
// (N9: time is virtual) — they consume internal/clock.Clock so simulation
// runs are deterministic and replayable. This package is deliberately
// exempt: it is not part of Buildflow's control plane, it is a stand-in for
// an external system (AWS itself) that Buildflow's control plane must cope
// with as-is. Real AWS does not wait for Buildflow's virtual clock to boot
// an instance, so neither does this fake — it uses a small amount of real
// wall-clock asynchrony (time.AfterFunc) to simulate boot latency. The
// instant recorded on resources (launch times, etc.) comes from an injected
// func() time.Time so tests can still get deterministic timestamps; only
// the state-transition scheduling is real-time-based, and even that is
// injectable down to zero via SetBootLatency for fast tests.
package fakeaws
