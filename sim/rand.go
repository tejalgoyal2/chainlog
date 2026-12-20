// Package sim is a deterministic simulator for the raft package.
//
// One seed fixes everything: message delays, drops, duplicates, partitions,
// crashes, client commands and every node's election randomness. Time is
// virtual and advances only by popping the next event from a queue, so a run
// never sleeps, never reads the wall clock and never depends on goroutine
// scheduling. The same seed therefore replays the same run, byte for byte, on
// any machine.
package sim

// Rand is a small seeded PRNG (splitmix64). It is implemented here rather than
// taken from math/rand so that the stream for a given seed can never change
// underneath a recorded failing seed when the Go toolchain is upgraded.
type Rand struct{ state uint64 }

// NewRand returns a generator for seed.
func NewRand(seed uint64) *Rand { return &Rand{state: seed} }

// Stream derives an independent generator for a named purpose from the run seed.
// Keeping the network, the chaos schedule, the clients and each node on their
// own streams means that changing how many numbers one consumer draws does not
// shift what the others see.
func Stream(seed uint64, label string, id int) *Rand {
	h := uint64(14695981039346656037) // FNV-1a over the label
	for i := 0; i < len(label); i++ {
		h = (h ^ uint64(label[i])) * 1099511628211
	}
	r := NewRand(seed ^ h ^ uint64(id)*0x9e3779b97f4a7c15)
	r.Uint64() // decorrelate from the raw seed
	return r
}

// Uint64 returns the next 64 random bits.
func (r *Rand) Uint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// Intn returns a uniform value in [0, n) without modulo bias.
func (r *Rand) Intn(n int) int {
	if n <= 0 {
		panic("sim: Intn needs n > 0")
	}
	un := uint64(n)
	threshold := -un % un // values below this would bias the result
	for {
		if v := r.Uint64(); v >= threshold {
			return int(v % un)
		}
	}
}

// Range returns a uniform value in [lo, hi].
func (r *Rand) Range(lo, hi int) int { return lo + r.Intn(hi-lo+1) }

// Chance reports true with probability permille/1000.
func (r *Rand) Chance(permille int) bool { return r.Intn(1000) < permille }

// Shuffle permutes xs in place (Fisher-Yates).
func (r *Rand) Shuffle(xs []int) {
	for i := len(xs) - 1; i > 0; i-- {
		j := r.Intn(i + 1)
		xs[i], xs[j] = xs[j], xs[i]
	}
}
