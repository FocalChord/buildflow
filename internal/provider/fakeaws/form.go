package fakeaws

import (
	"net/url"
	"regexp"
	"sort"
	"strconv"
)

// form wraps the url.Values decoded from an AWS query-protocol POST body,
// adding a helper for the two list-indexing conventions the SDK emits: EC2's
// ec2query style (e.g. "InstanceIds.1") and Auto Scaling's awsQuery style
// (e.g. "AutoScalingGroupNames.member.1"). Both are "prefix, dot, 1-based
// index, optional trailing path" — callers just vary the prefix (including
// a literal ".member" segment for Auto Scaling callers) to handle either.
type form struct {
	values url.Values
}

// newForm parses a form-urlencoded request body into a form.
func newForm(values url.Values) *form {
	return &form{values: values}
}

// Get returns the first value associated with key, or "" if it is absent.
func (f *form) Get(key string) string { return f.values.Get(key) }

// Has reports whether key is present in the form, even with an empty value.
func (f *form) Has(key string) bool {
	_, ok := f.values[key]
	return ok
}

// listIndexPattern matches "<escaped prefix>.<digits>" optionally followed
// by more path segments, e.g. "LaunchTemplateConfigs.1" or
// "LaunchTemplateConfigs.1.Overrides.2".
func listIndexPattern(prefix string) *regexp.Regexp {
	return regexp.MustCompile(`^` + regexp.QuoteMeta(prefix) + `\.(\d+)(\..*)?$`)
}

// Indices scans the form for keys shaped "<prefix>.<N>[.<rest>]" and returns
// the sorted, distinct set of indices N actually present. This is the one
// generic list-walking primitive both EC2's bare-index lists and Auto
// Scaling's ".member"-indexed lists are read through: pass "InstanceIds" for
// the former or "AvailabilityZones.member" for the latter.
func (f *form) Indices(prefix string) []int {
	re := listIndexPattern(prefix)
	seen := make(map[int]bool)
	for key := range f.values {
		m := re.FindStringSubmatch(key)
		if m == nil {
			continue
		}
		n, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		seen[n] = true
	}
	out := make([]int, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Ints(out)
	return out
}
