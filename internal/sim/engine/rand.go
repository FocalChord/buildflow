package engine

import (
	"hash/fnv"
	"math"
	"math/rand/v2"
)

// Rand is a deterministic random stream. It wraps math/rand/v2's PCG so the
// sequence is fully determined by (seed, stream name) and stable across
// platforms and Go releases of the same major PCG algorithm.
type Rand struct {
	src *rand.Rand
}

func newRand(seed uint64, name string) *Rand {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	return &Rand{src: rand.New(rand.NewPCG(seed, h.Sum64()))}
}

// Uint64 returns a uniformly distributed 64-bit value.
func (r *Rand) Uint64() uint64 { return r.src.Uint64() }

// IntN returns a uniform int in [0, n). It panics if n <= 0.
func (r *Rand) IntN(n int) int { return r.src.IntN(n) }

// Float64 returns a uniform float64 in [0, 1).
func (r *Rand) Float64() float64 { return r.src.Float64() }

// Perm returns a deterministic pseudo-random permutation of [0, n).
func (r *Rand) Perm(n int) []int { return r.src.Perm(n) }

// ExpDuration draws from an exponential distribution with the given mean,
// truncated at 64x the mean to keep event horizons finite.
func (r *Rand) ExpDuration(mean float64) float64 {
	d := r.src.ExpFloat64() * mean
	if maxD := mean * 64; d > maxD {
		d = maxD
	}
	return d
}

// LogNormal draws from a log-normal distribution parameterized by the mean
// and sigma of the underlying normal. CI step durations are heavy-tailed
// (P4); log-normal is the standard workhorse for that shape.
func (r *Rand) LogNormal(mu, sigma float64) float64 {
	return math.Exp(r.src.NormFloat64()*sigma + mu)
}

// NormFloat64 returns a standard normal draw.
func (r *Rand) NormFloat64() float64 { return r.src.NormFloat64() }
