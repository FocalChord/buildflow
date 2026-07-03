package scenario

// customChecks are named scenario-specific assertions beyond the global
// invariants — each of goal §5's named worlds registers its sharp edge
// here. A check receives the finished run and returns an error to fail it.
var customChecks = map[string]func(*Spec, *Result) error{}
