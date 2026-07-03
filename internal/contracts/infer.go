package contracts

import (
	"strings"

	"github.com/buildflow-dev/buildflow/internal/core"
)

// StepMeta is what the platform knows about a step before it runs — the
// inputs to contract inference (§4.4: "inferred by default, user-overridable").
type StepMeta struct {
	// Name is the step's name in the pipeline definition.
	Name string
	// Environment is the deployment environment the step targets, if any.
	Environment string
	// UsesOIDC reports whether the step requests cloud credentials via OIDC —
	// a strong signal of external side effects.
	UsesOIDC bool
	// Override is the user's explicit contract choice, which always wins.
	Override *core.Contract
}

// deploySignals are name fragments that mark a step as side-effectful.
// The list errs toward over-matching: a false PROTECTED costs machine-
// minutes, a false RESTARTABLE costs an incident (§4.4), so ambiguous
// names get the expensive guarantee and users opt out via Override.
var deploySignals = []string{
	"deploy", "release", "publish", "promote", "provision", "rollout",
	"rollback", "migrate", "apply", "upgrade", "push", "ship", "upload",
}

// Infer derives a step's contract from its semantics. Deployment
// environments, OIDC credential use, and deploy-shaped names infer
// PROTECTED; everything else defaults to RESTARTABLE (idempotent
// compile-and-test is the platform majority, P3). CHECKPOINTABLE is opt-in
// only, via Override — inference never volunteers a weaker-than-observed
// guarantee.
func Infer(m StepMeta) core.Contract {
	if m.Override != nil {
		return *m.Override
	}
	if m.Environment != "" || m.UsesOIDC {
		return PROTECTED
	}
	name := strings.ToLower(m.Name)
	for _, sig := range deploySignals {
		if strings.Contains(name, sig) {
			return PROTECTED
		}
	}
	return RESTARTABLE
}
