package sim

// network holds the fault model of the simulated links. It makes no random
// choices itself: the cluster draws from the network's own PRNG stream.
type network struct {
	rng *Rand
	// blocked[a][b] drops every message sent from node a to node b. The matrix
	// is directional, so asymmetric partitions (a hears b but b cannot hear a)
	// are expressible.
	blocked [][]bool

	dropPM  int  // per-message drop probability, in permille
	dupPM   int  // probability a message is delivered twice
	spikePM int  // probability a message takes a long detour
	minD    Time // base one-way latency range
	maxD    Time
}

func newNetwork(n int, rng *Rand) *network {
	b := make([][]bool, n)
	for i := range b {
		b[i] = make([]bool, n)
	}
	return &network{rng: rng, blocked: b, minD: 1, maxD: 12}
}

func (nw *network) healLinks() {
	for i := range nw.blocked {
		for j := range nw.blocked[i] {
			nw.blocked[i][j] = false
		}
	}
}

// calm turns off random message faults and latency spikes.
func (nw *network) calm() {
	nw.dropPM, nw.dupPM, nw.spikePM = 0, 0, 0
	nw.minD, nw.maxD = 1, 8
}

// delay draws one message's latency. Because each message draws independently,
// two messages sent in order can arrive swapped: reordering needs no extra knob.
func (nw *network) delay() Time {
	d := nw.minD + Time(nw.rng.Intn(int(nw.maxD-nw.minD)+1))
	if nw.rng.Chance(nw.spikePM) {
		d += Time(nw.rng.Range(50, 400))
	}
	return d
}

// anyBlocked reports whether any link is currently cut.
func (nw *network) anyBlocked() bool {
	for i := range nw.blocked {
		for j := range nw.blocked[i] {
			if nw.blocked[i][j] {
				return true
			}
		}
	}
	return false
}
