package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"time"
)

// faultLog writes one line per fault event with the time since the run began,
// and counts what was injected for the summary.
type faultLog struct {
	mu  sync.Mutex
	f   *os.File
	clk clock

	kills, leaderKills, pauses, leaderPauses, isolations, splits, majorityLosses int
	failures                                                                     int // fault commands that returned an error
}

func (l *faultLog) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(l.f, "%9.3fs  %s\n", float64(l.clk.now())/1e9, fmt.Sprintf(format, args...))
}

func (l *faultLog) count(f func(l *faultLog)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f(l)
}

// nemesis injects faults on a schedule drawn from one seeded generator. The
// choices are reproducible from the seed; the timing of their effects is not,
// because the processes and the kernel are real.
//
// Faults are episodes: inject, hold for a random while, heal. Several episodes
// can overlap, which is how "several faults at once" arises, but the nodes they
// touch are disjoint and at most maxFaulty are faulty at a time, so a majority
// of five is never gone for longer than a majority-loss episode, which is
// short on purpose.
type nemesis struct {
	cl  *cluster
	log *faultLog
	clk clock
	rng *rand.Rand
	fo  *failoverProbe

	mu        sync.Mutex
	faulty    map[int]bool // node ids with an active fault
	exclusive bool         // a leader-kill measurement is in progress
	splitSeq  int
	wg        sync.WaitGroup
}

const maxFaulty = 2 // of five nodes; a majority is three

func newNemesis(cl *cluster, log *faultLog, clk clock, seed uint64, fo *failoverProbe) *nemesis {
	return &nemesis{cl: cl, log: log, clk: clk, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), fo: fo, faulty: map[int]bool{}}
}

// between draws a duration in [lo, hi).
func (n *nemesis) between(lo, hi time.Duration) time.Duration {
	return lo + time.Duration(n.rng.Int64N(int64(hi-lo)))
}

// reserve marks nodes faulty if the budget allows.
func (n *nemesis) reserve(limit int, ids ...int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.exclusive || len(n.faulty)+len(ids) > limit {
		return false
	}
	for _, id := range ids {
		if n.faulty[id] {
			return false
		}
	}
	for _, id := range ids {
		n.faulty[id] = true
	}
	return true
}

func (n *nemesis) release(ids ...int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, id := range ids {
		delete(n.faulty, id)
	}
}

// healthy returns the nodes with no active fault, in random order.
func (n *nemesis) healthy() []*target {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []*target
	for _, t := range n.cl.nodes {
		if !n.faulty[t.id] {
			out = append(out, t)
		}
	}
	n.rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// run injects faults until ctx ends, then waits for running episodes to heal.
func (n *nemesis) run(ctx context.Context) {
	for {
		if !sleepCtx(ctx, n.between(1*time.Second, 4*time.Second)) {
			break
		}
		// A fault that has started must be able to finish its docker command
		// even if the run's time is up, or the cluster is left half broken.
		n.step(context.WithoutCancel(ctx))
	}
	n.wg.Wait()
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

type action struct {
	name   string
	weight int
	run    func(ctx context.Context) bool // false if it could not start
}

func (n *nemesis) step(ctx context.Context) {
	acts := []action{
		{"kill-random", 14, n.killRandom},
		{"kill-leader", 22, n.killLeader},
		{"pause-random", 10, n.pauseRandom},
		{"pause-leader", 12, n.pauseLeader},
		{"isolate-leader", 12, n.isolateLeader},
		{"split", 12, n.splitMinority},
		{"combo", 12, n.combo},
		{"majority-loss", 4, n.majorityLoss},
	}
	total := 0
	for _, a := range acts {
		total += a.weight
	}
	r := n.rng.IntN(total)
	for _, a := range acts {
		if r < a.weight {
			a.run(ctx)
			return
		}
		r -= a.weight
	}
}

// episode runs inject, then hold, then heal on its own goroutine. Heal uses a
// fresh context so that a run that is ending still repairs what it broke.
func (n *nemesis) episode(ids []int, hold time.Duration, inject func() error, heal func(context.Context) error) {
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		defer n.release(ids...)
		if err := inject(); err != nil {
			n.log.logf("ERROR inject nodes %v: %v", ids, err)
			n.log.count(func(l *faultLog) { l.failures++ })
		}
		time.Sleep(hold)
		hctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := heal(hctx); err != nil {
			n.log.logf("ERROR heal nodes %v: %v", ids, err)
			n.log.count(func(l *faultLog) { l.failures++ })
		}
	}()
}

func (n *nemesis) killEpisode(ctx context.Context, t *target, hold time.Duration, why string) {
	n.log.logf("KILL    n%d (SIGKILL, %s), restart in %v", t.id, why, hold.Round(time.Millisecond))
	n.episode([]int{t.id}, hold,
		func() error { return n.cl.kill(ctx, t) },
		func(hctx context.Context) error {
			n.log.logf("START   n%d", t.id)
			return n.cl.start(hctx, t)
		})
}

func (n *nemesis) killRandom(ctx context.Context) bool {
	h := n.healthy()
	if len(h) == 0 || !n.reserve(maxFaulty, h[0].id) {
		return false
	}
	n.log.count(func(l *faultLog) { l.kills++ })
	n.killEpisode(ctx, h[0], n.between(500*time.Millisecond, 5*time.Second), "random node")
	return true
}

// killLeader measures failover: it runs alone, kills the leader, and times how
// long until the first append succeeds. No other fault starts meanwhile, so the
// number is for one leader lost out of five healthy nodes, under client load.
func (n *nemesis) killLeader(ctx context.Context) bool {
	ldr := n.cl.leader(ctx)
	if ldr == nil {
		return false
	}
	n.mu.Lock()
	if n.exclusive || len(n.faulty) > 0 {
		n.mu.Unlock()
		return false
	}
	n.exclusive = true
	n.faulty[ldr.id] = true
	n.mu.Unlock()

	hold := n.between(1*time.Second, 5*time.Second)
	n.log.count(func(l *faultLog) { l.kills++; l.leaderKills++ })
	n.log.logf("KILL    n%d (SIGKILL, leader), restart in %v", ldr.id, hold.Round(time.Millisecond))
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		defer n.release(ldr.id)
		// The signal lands somewhere between the start of the docker command
		// and its return. Time from the start, so the number is an upper
		// bound that includes the command's own latency, which the log shows.
		killed := n.clk.now()
		if err := n.cl.kill(ctx, ldr); err != nil {
			n.log.logf("ERROR kill n%d: %v", ldr.id, err)
			n.log.count(func(l *faultLog) { l.failures++ })
		}
		cmdTook := time.Duration(n.clk.now() - killed)
		measured := make(chan struct{})
		go func() {
			defer close(measured)
			d, ok := n.fo.measure(ctx, killed, 60*time.Second)
			if ok {
				n.log.logf("FAILOVER after killing n%d: first append acknowledged after %v (from the start of a docker kill that took %v)", ldr.id, d.Round(time.Millisecond), cmdTook.Round(time.Millisecond))
				n.fo.recordKillLatency(cmdTook)
			} else {
				n.log.logf("FAILOVER after killing n%d: no append acknowledged within the limit", ldr.id)
				n.diagnose(ctx)
			}
		}()
		// The node comes back after its hold whether or not a new leader has
		// appeared; exclusivity ends once the measurement does.
		time.Sleep(max(0, hold-time.Duration(n.clk.now()-killed)))
		hctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		n.log.logf("START   n%d", ldr.id)
		if err := n.cl.start(hctx, ldr); err != nil {
			n.log.logf("ERROR start n%d: %v", ldr.id, err)
			n.log.count(func(l *faultLog) { l.failures++ })
		}
		<-measured
		n.mu.Lock()
		n.exclusive = false
		n.mu.Unlock()
	}()
	return true
}

// diagnose writes what each published port and each container says right now,
// for a failure that needs explaining after the fact.
func (n *nemesis) diagnose(ctx context.Context) {
	for _, st := range n.cl.statuses(ctx, time.Second) {
		n.log.logf("  DIAG   port %d: node %d %s term %d leader %d length %d", 8000+st.node.id, st.Id, st.State, st.Term, st.Leader, st.Length)
	}
	if out, err := docker(ctx, "ps", "-a", "--filter", "name="+n.cl.project+"-", "--format", "{{.Names}} {{.Status}}"); err == nil {
		for _, line := range strings.Split(out, "\n") {
			n.log.logf("  DIAG   %s", line)
		}
	}
}

func (n *nemesis) pauseEpisode(ctx context.Context, t *target, hold time.Duration, why string) {
	n.log.logf("PAUSE   n%d (%s), unpause in %v", t.id, why, hold.Round(time.Millisecond))
	n.log.count(func(l *faultLog) {
		l.pauses++
		if why == "leader" {
			l.leaderPauses++
		}
	})
	n.episode([]int{t.id}, hold,
		func() error { return n.cl.pause(ctx, t) },
		func(hctx context.Context) error {
			n.log.logf("UNPAUSE n%d", t.id)
			return n.cl.unpause(hctx, t)
		})
}

func (n *nemesis) pauseRandom(ctx context.Context) bool {
	h := n.healthy()
	if len(h) == 0 || !n.reserve(maxFaulty, h[0].id) {
		return false
	}
	n.pauseEpisode(ctx, h[0], n.between(1*time.Second, 8*time.Second), "random node")
	return true
}

func (n *nemesis) pauseLeader(ctx context.Context) bool {
	ldr := n.cl.leader(ctx)
	if ldr == nil || !n.reserve(maxFaulty, ldr.id) {
		return false
	}
	n.pauseEpisode(ctx, ldr, n.between(1*time.Second, 8*time.Second), "leader")
	return true
}

func (n *nemesis) isolateEpisode(ctx context.Context, t *target, hold time.Duration, why string) {
	n.log.logf("ISOLATE n%d (%s) from the peer network, rejoin in %v", t.id, why, hold.Round(time.Millisecond))
	n.log.count(func(l *faultLog) { l.isolations++ })
	n.episode([]int{t.id}, hold,
		func() error { return n.cl.isolate(ctx, t) },
		func(hctx context.Context) error {
			n.log.logf("REJOIN  n%d", t.id)
			return n.cl.rejoin(hctx, t)
		})
}

func (n *nemesis) isolateLeader(ctx context.Context) bool {
	ldr := n.cl.leader(ctx)
	if ldr == nil || !n.reserve(maxFaulty, ldr.id) {
		return false
	}
	n.isolateEpisode(ctx, ldr, n.between(2*time.Second, 10*time.Second), "leader")
	return true
}

// splitMinority cuts two nodes off from the other three. The two can still
// reach each other, so a stale leader among them keeps talking to its partner.
// If the leader is one of them, this is the case where the minority side holds
// the old leader.
func (n *nemesis) splitMinority(ctx context.Context) bool {
	h := n.healthy()
	if len(h) < 2 {
		return false
	}
	pair := []*target{h[0], h[1]}
	if ldr := n.cl.leader(ctx); ldr != nil && n.rng.IntN(2) == 0 {
		for _, t := range h[1:] {
			if t.id == ldr.id {
				pair = []*target{ldr, h[0]}
				if h[0].id == ldr.id {
					pair = []*target{ldr, h[1]}
				}
				break
			}
		}
	}
	ids := []int{pair[0].id, pair[1].id}
	if !n.reserve(maxFaulty, ids...) {
		return false
	}
	n.mu.Lock()
	n.splitSeq++
	seq := n.splitSeq
	n.mu.Unlock()
	hold := n.between(2*time.Second, 10*time.Second)
	n.log.logf("SPLIT   minority {n%d,n%d} | majority {rest}, heal in %v", ids[0], ids[1], hold.Round(time.Millisecond))
	n.log.count(func(l *faultLog) { l.splits++ })
	n.episode(ids, hold,
		func() error { return n.cl.split(ctx, seq, pair) },
		func(hctx context.Context) error {
			n.log.logf("HEAL    split {n%d,n%d}", ids[0], ids[1])
			return n.cl.unsplit(hctx, seq, pair)
		})
	return true
}

// combo starts two different faults on two different nodes at the same moment.
func (n *nemesis) combo(ctx context.Context) bool {
	h := n.healthy()
	if len(h) < 2 || !n.reserve(maxFaulty, h[0].id, h[1].id) {
		return false
	}
	// reserve marked both nodes; each episode releases its own.
	n.log.logf("COMBO   two faults at once on n%d and n%d", h[0].id, h[1].id)
	kinds := n.rng.Perm(3)
	for i, t := range h[:2] {
		switch kinds[i] {
		case 0:
			n.log.count(func(l *faultLog) { l.kills++ })
			n.killEpisode(ctx, t, n.between(1*time.Second, 5*time.Second), "combo")
		case 1:
			n.pauseEpisode(ctx, t, n.between(1*time.Second, 6*time.Second), "combo")
		default:
			n.isolateEpisode(ctx, t, n.between(2*time.Second, 8*time.Second), "combo")
		}
	}
	return true
}

// majorityLoss kills three nodes at once and restarts them a few seconds
// later: the cluster has no quorum for that long, then must recover from three
// WALs at once. It only starts when nothing else is faulty.
func (n *nemesis) majorityLoss(ctx context.Context) bool {
	h := n.healthy()
	if len(h) < 5 || !n.reserve(3, h[0].id, h[1].id, h[2].id) {
		return false
	}
	hold := n.between(1500*time.Millisecond, 4*time.Second)
	n.log.logf("MAJORITY-LOSS kill n%d n%d n%d, restart in %v", h[0].id, h[1].id, h[2].id, hold.Round(time.Millisecond))
	n.log.count(func(l *faultLog) { l.kills += 3; l.majorityLosses++ })
	ids := []int{h[0].id, h[1].id, h[2].id}
	nodes := h[:3]
	n.episode(ids, hold,
		func() error {
			var first error
			for _, t := range nodes {
				if err := n.cl.kill(ctx, t); err != nil && first == nil {
					first = err
				}
			}
			return first
		},
		func(hctx context.Context) error {
			var first error
			for _, t := range nodes {
				n.log.logf("START   n%d", t.id)
				if err := n.cl.start(hctx, t); err != nil && first == nil {
					first = err
				}
			}
			return first
		})
	return true
}
