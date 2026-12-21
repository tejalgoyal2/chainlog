package sim

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

var (
	seedsFlag     = flag.Int("seeds", 100, "how many seeds TestSeeds sweeps, per cluster size")
	seedStartFlag = flag.Uint64("seed-start", 1, "first seed of the sweep")
	nodesFlag     = flag.String("nodes", "3,5", "comma-separated cluster sizes to sweep")
	modesFlag     = flag.String("modes", "off,on", "comma-separated raft settings to sweep: off, prevote, checkquorum, on (both)")
	compareFlag   = flag.Bool("compare", false, "TestCompareModes: print the term, election and deposal distributions per setting")
	seedFlag      = flag.Uint64("seed", 0, "TestReplay: the seed to replay")
	traceFlag     = flag.String("trace-out", "", "TestReplay: write the full event trace to this file ('-' for stdout)")
	snapEveryFlag = flag.Int("snap-every", 8, "TestSeeds: compact each node's log every this many applied entries (0 = never)")
	linEveryFlag  = flag.Int("lin-every", 1, "TestSeeds: check client-history linearizability on every Nth seed (0 = never)")
	linLimitFlag  = flag.Duration("lin-timeout", 10*time.Second, "linearizability check time limit per history; a timeout is inconclusive, not a pass")
)

// writeViz writes Porcupine's HTML visualization of a failed history to a temp
// file and returns its path.
func writeViz(r Result) string {
	f, err := os.CreateTemp("", fmt.Sprintf("chainlog-seed%d-n%d-*.html", r.Seed, r.Nodes))
	if err != nil {
		return "(could not create the visualization file: " + err.Error() + ")"
	}
	defer f.Close()
	if err := Visualize(r.History, f); err != nil {
		return "(visualization failed: " + err.Error() + ")"
	}
	return filepath.Clean(f.Name())
}

func nodeSizes(t testing.TB) []int {
	var out []int
	for _, s := range strings.Split(*nodesFlag, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 1 {
			t.Fatalf("bad -nodes value %q", *nodesFlag)
		}
		out = append(out, n)
	}
	return out
}

// mode is one setting of the raft options under test.
type mode struct {
	name                 string
	preVote, checkQuorum bool
}

var allModes = []mode{
	{"off", false, false},
	{"prevote", true, false},
	{"checkquorum", false, true},
	{"on", true, true},
}

func modeList(t testing.TB) []mode {
	var out []mode
	for _, s := range strings.Split(*modesFlag, ",") {
		s = strings.TrimSpace(s)
		found := false
		for _, m := range allModes {
			if m.name == s {
				out, found = append(out, m), true
			}
		}
		if !found {
			t.Fatalf("bad -modes value %q", s)
		}
	}
	return out
}

func (m mode) config(seed uint64, nodes int) Config {
	return Config{Seed: seed, Nodes: nodes, PreVote: m.preVote, CheckQuorum: m.checkQuorum, SnapshotEvery: *snapEveryFlag}
}

func replayCmd(seed uint64, nodes int, m mode) string {
	return fmt.Sprintf("go test ./sim -run TestReplay -seed=%d -nodes=%d -modes=%s -v", seed, nodes, m.name)
}

// TestSeeds runs many seeds, each a fresh cluster under a different fault
// schedule, and fails with a replay command for every seed that breaks an
// invariant.
//
//	go test ./sim -run TestSeeds -seeds=2000
func TestSeeds(t *testing.T) {
	for _, m := range modeList(t) {
		for _, n := range nodeSizes(t) {
			t.Run(fmt.Sprintf("%s/%d", m.name, n), func(t *testing.T) { sweep(t, n, m) })
		}
	}
}

func sweep(t *testing.T, nodes int, m mode) {
	start := time.Now()
	seeds := *seedsFlag
	results := make([]Result, seeds)
	lin := make([]linOutcome, seeds)
	var wg sync.WaitGroup
	jobs := make(chan int)
	for w := 0; w < runtime.GOMAXPROCS(0); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				r := Run(m.config(*seedStartFlag+uint64(i), nodes))
				if r.Violation == nil && *linEveryFlag > 0 && i%*linEveryFlag == 0 {
					began := time.Now()
					lin[i].checked = true
					lin[i].res = CheckLinearizable(r.History, *linLimitFlag)
					lin[i].took = time.Since(began)
				}
				results[i] = r
			}
		}()
	}
	for i := 0; i < seeds; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	var tot Stats
	var ls linStats
	failed, withInstall := 0, 0
	for i, r := range results {
		ls.add(lin[i], r)
		if lin[i].res == porcupine.Illegal {
			failed++
			if failed <= 5 {
				t.Errorf("seed %d (%d nodes): history of %d ops is not linearizable\n  replay: %s\n  visualization: %s",
					r.Seed, nodes, len(r.History), replayCmd(r.Seed, nodes, m), writeViz(r))
			}
			continue
		}
		if lin[i].res == porcupine.Unknown {
			t.Logf("seed %d (%d nodes): linearizability check inconclusive after %v (%d ops, %d pending appends); replay: %s",
				r.Seed, nodes, *linLimitFlag, len(r.History), r.Stats.PendingOps, replayCmd(r.Seed, nodes, m))
		}
		tot.Events += r.Stats.Events
		tot.MessagesSent += r.Stats.MessagesSent
		tot.DroppedRandom += r.Stats.DroppedRandom
		tot.DroppedPartiton += r.Stats.DroppedPartiton
		tot.DroppedNodeDown += r.Stats.DroppedNodeDown
		tot.Duplicated += r.Stats.Duplicated
		tot.BatchedReadies += r.Stats.BatchedReadies
		tot.Partitions += r.Stats.Partitions
		tot.Crashes += r.Stats.Crashes
		tot.LeaderElections += r.Stats.LeaderElections
		tot.CommandsSent += r.Stats.CommandsSent
		tot.CommandsAcked += r.Stats.CommandsAcked
		tot.LogLength += r.Stats.LogLength
		tot.Snapshots += r.Stats.Snapshots
		tot.Installs += r.Stats.Installs
		tot.Chunks += r.Stats.Chunks
		tot.InstallCrashes += r.Stats.InstallCrashes
		if r.Stats.Installs > 0 {
			withInstall++
		}
		if r.Violation != nil {
			failed++
			if failed <= 5 {
				t.Errorf("seed %d (%d nodes): %v\n  replay: %s\n  last events:\n    %s",
					r.Seed, nodes, r.Violation, replayCmd(r.Seed, nodes, m), strings.Join(r.Tail[max(0, len(r.Tail)-12):], "    "))
			}
		}
	}
	t.Logf("%d nodes, pre-vote and CheckQuorum %s: %d seeds, %d failed, %v | %d events, %d msgs (%d dropped, %d partitioned, %d to crashed nodes, %d duplicated), %d partitions, %d crashes, %d elections, %d/%d commands acked, %d log entries committed, %d leader saves of 2+ entries",
		nodes, m.name, seeds, failed, time.Since(start).Round(time.Millisecond), tot.Events, tot.MessagesSent,
		tot.DroppedRandom, tot.DroppedPartiton, tot.DroppedNodeDown, tot.Duplicated,
		tot.Partitions, tot.Crashes, tot.LeaderElections, tot.CommandsAcked, tot.CommandsSent, tot.LogLength, tot.BatchedReadies)
	if *snapEveryFlag > 0 {
		t.Logf("compaction every %d applied entries: %d snapshots taken, %d installed on a follower (%d of %d runs had one), %d chunks stored, %d crashes of a node mid-install",
			*snapEveryFlag, tot.Snapshots, tot.Installs, withInstall, seeds, tot.Chunks, tot.InstallCrashes)
	}
	t.Log(ls.String(nodes))
	// A history with many unresolved appends can defeat the search. That is
	// inconclusive, not a pass and not a failure, but if it becomes common the
	// check has stopped covering the sweep, so it fails the run.
	if ls.unknown*1000 > ls.checked {
		t.Errorf("%d of %d linearizability checks were inconclusive (more than 0.1%%)", ls.unknown, ls.checked)
	}
	if failed > 5 {
		t.Errorf("... and %d more failing seeds", failed-5)
	}
}

type linOutcome struct {
	checked bool
	res     porcupine.CheckResult
	took    time.Duration
}

// linStats summarizes the Porcupine side of a sweep.
type linStats struct {
	checked, illegal, unknown int
	ops, pending, maxOps      int
	checkTime, maxCheck       time.Duration
}

func (l *linStats) add(o linOutcome, r Result) {
	if !o.checked {
		return
	}
	l.checked++
	switch o.res {
	case porcupine.Illegal:
		l.illegal++
	case porcupine.Unknown:
		l.unknown++
	}
	l.ops += len(r.History)
	l.pending += r.Stats.PendingOps
	l.maxOps = max(l.maxOps, len(r.History))
	l.checkTime += o.took
	l.maxCheck = max(l.maxCheck, o.took)
}

func (l linStats) String(nodes int) string {
	if l.checked == 0 {
		return fmt.Sprintf("%d nodes: linearizability not checked", nodes)
	}
	return fmt.Sprintf("%d nodes: linearizability checked on %d seeds: %d illegal, %d timed out | history length avg %.0f, max %d, pending appends avg %.1f | check time avg %v, max %v",
		nodes, l.checked, l.illegal, l.unknown, float64(l.ops)/float64(l.checked), l.maxOps,
		float64(l.pending)/float64(l.checked), (l.checkTime / time.Duration(l.checked)).Round(time.Microsecond), l.maxCheck.Round(time.Millisecond))
}

// TestReplay re-runs one seed, optionally dumping the whole trace.
//
//	go test ./sim -run TestReplay -seed=1234 -nodes=5 -v -trace-out=-
func TestReplay(t *testing.T) {
	if *seedFlag == 0 {
		t.Skip("pass -seed=N to replay a seed")
	}
	nodes := nodeSizes(t)[0]
	cfg := modeList(t)[0].config(*seedFlag, nodes)
	if *traceFlag == "-" {
		cfg.Trace = os.Stdout
	} else if *traceFlag != "" {
		f, err := os.Create(*traceFlag)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		cfg.Trace = f
	}
	r := Run(cfg)
	t.Logf("seed %d, %d nodes: %d events, trace %s, end t=%d", r.Seed, r.Nodes, r.Stats.Events, r.TraceHash[:16], r.EndTime)
	if r.Violation != nil {
		t.Fatalf("%v\nlast events:\n%s", r.Violation, strings.Join(r.Tail, ""))
	}
	res := CheckLinearizable(r.History, *linLimitFlag)
	t.Logf("history: %d ops (%d pending), linearizability %s", len(r.History), r.Stats.PendingOps, res)
	if res == porcupine.Illegal {
		t.Fatalf("history is not linearizable; visualization: %s", writeViz(r))
	} else if res != porcupine.Ok {
		t.Logf("linearizability check inconclusive (timed out after %v); raise -lin-timeout", *linLimitFlag)
	}
}

// TestDeterministicTrace is the property everything else rests on: one seed,
// one history. The full trace bytes (not only a hash) must match across runs.
func TestDeterministicTrace(t *testing.T) {
	for _, m := range []mode{allModes[0], allModes[3]} {
		for _, nodes := range []int{3, 5} {
			for _, seed := range []uint64{1, 2, 42, 20260101} {
				var a, b bytes.Buffer
				ca, cb := m.config(seed, nodes), m.config(seed, nodes)
				ca.Trace, cb.Trace = &a, &b
				ra, rb := Run(ca), Run(cb)
				if ra.TraceHash != rb.TraceHash || !bytes.Equal(a.Bytes(), b.Bytes()) {
					t.Fatalf("seed %d, %d nodes, %s: two runs produced different traces", seed, nodes, m.name)
				}
				if a.Len() == 0 || ra.Stats.Events < 1000 {
					t.Fatalf("seed %d: trace suspiciously small (%d bytes, %d events)", seed, a.Len(), ra.Stats.Events)
				}
			}
		}
	}
}

func TestDifferentSeedsDiffer(t *testing.T) {
	seen := map[string]uint64{}
	for seed := uint64(1); seed <= 20; seed++ {
		h := Run(Config{Seed: seed, Nodes: 3}).TraceHash
		if prev, dup := seen[h]; dup {
			t.Fatalf("seeds %d and %d produced the same trace", prev, seed)
		}
		seen[h] = seed
	}
}

// TestGoldenTraces pins the trace hash of one seed, with pre-vote and
// CheckQuorum off and on, and with compaction off and on. The PRNG, the event order
// and the trace format are all defined in this repo, so these hashes must come
// out the same on every OS and architecture; a mismatch in CI means platform
// behaviour (map order, scheduling, formatting) leaked into a run. When the
// protocol or the simulator changes on purpose, the hashes change too: re-run,
// read the failure, and paste the new values.
func TestGoldenTraces(t *testing.T) {
	golden := []struct {
		seed  uint64
		nodes int
		mode  mode
		snap  int
		hash  string
	}{
		{1, 3, allModes[0], 0, "ea9a64a9bc99e0745ad63c50cbd3bf79b260f20d0f2fc9761f85882fbb4f8321"},
		{1, 5, allModes[0], 0, "71b740be54746433c7d95ca37dd354556d5692124d996c2f642969a6d2e82523"},
		{1, 3, allModes[3], 0, "923e87fea8faff077c8dbe53a4e5be27b84c555c132fbbe65dac2abf36b8a5f5"},
		{1, 5, allModes[3], 0, "a43e63b7eb8534369e8a0928b54eb08b0a52f418ebc3cd074a10776f44f44b20"},
		{1, 3, allModes[0], 8, "ea68cbc1cf8dcd4eb45e1a033b8c470fbbb7b64f9f3040157a59d67eedb6c105"},
		{1, 5, allModes[3], 8, "c5f51d91c39daffe60f6f21fbd7889fd2de61092b91c19448217a0968ae1bd53"},
	}
	for _, g := range golden {
		cfg := g.mode.config(g.seed, g.nodes)
		cfg.SnapshotEvery = g.snap
		r := Run(cfg)
		if r.Violation != nil {
			t.Fatalf("seed %d: %v", g.seed, r.Violation)
		}
		if r.TraceHash != g.hash {
			t.Errorf("seed %d, %d nodes, %s, compaction every %d: trace hash %s, golden %s", g.seed, g.nodes, g.mode.name, g.snap, r.TraceHash, g.hash)
		}
	}
}

// A node whose persisted log was altered must refuse to come back up on it,
// and the refusal must point at the altered entry.
func TestTamperedDiskIsRefusedOnRestart(t *testing.T) {
	// Either the periodic full check of every disk log or the restart refusal
	// sees the tampering first, depending on where a run's events fall. Both
	// must name the node and the first bad index, and across seeds the
	// restart refusal itself must be exercised.
	refused := 0
	for seed := uint64(1); seed <= 20; seed++ {
		r := Run(Config{Seed: seed, Nodes: 3, TamperAt: 10_000, TamperNode: 2})
		if r.Violation == nil || r.Violation.Invariant != InvHashChain {
			t.Fatalf("seed %d: want a hash-chain violation, got %v", seed, r.Violation)
		}
		d := r.Violation.Detail
		if !strings.Contains(d, "node 2") || !strings.Contains(d, "broken at index") {
			t.Fatalf("seed %d: detail does not name the node and index: %s", seed, d)
		}
		if strings.Contains(d, "refused to restart") {
			refused++
		}
	}
	if refused == 0 {
		t.Fatal("no run reached the restart refusal")
	}
}

// dist summarizes one number per run.
type dist struct{ v []int }

func (d *dist) add(x int) { d.v = append(d.v, x) }

func (d dist) String() string {
	s := append([]int(nil), d.v...)
	sort.Ints(s)
	at := func(p int) int { return s[max((p*len(s)+99)/100, 1)-1] }
	sum := 0
	for _, x := range s {
		sum += x
	}
	return fmt.Sprintf("median %d, p90 %d, p99 %d, max %d, mean %.2f, total %d", at(50), at(90), at(99), s[len(s)-1], float64(sum)/float64(len(s)), sum)
}

// TestCompareModes runs the same seeds under each setting and prints how the
// terms, the elections and the needless step-downs are distributed per run. It
// asserts only that no run breaks an invariant.
//
//	go test ./sim -run TestCompareModes -compare -seeds=2000 -modes=off,on -v
func TestCompareModes(t *testing.T) {
	if !*compareFlag {
		t.Skip("pass -compare to run")
	}
	for _, nodes := range nodeSizes(t) {
		for _, m := range modeList(t) {
			results := make([]Result, *seedsFlag)
			var wg sync.WaitGroup
			jobs := make(chan int)
			for w := 0; w < runtime.GOMAXPROCS(0); w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range jobs {
						results[i] = Run(m.config(*seedStartFlag+uint64(i), nodes))
					}
				}()
			}
			for i := range results {
				jobs <- i
			}
			close(jobs)
			wg.Wait()
			var maxTerm, campaigns, elected, needless dist
			withNeedless, failed := 0, 0
			for _, r := range results {
				if r.Violation != nil {
					failed++
					continue
				}
				maxTerm.add(int(r.Stats.MaxTerm))
				campaigns.add(r.Stats.Campaigns)
				elected.add(r.Stats.LeaderElections)
				needless.add(r.Stats.NeedlessDeposed)
				if r.Stats.NeedlessDeposed > 0 {
					withNeedless++
				}
			}
			t.Logf("%d nodes, %s, seeds %d-%d (%d failed)\n  highest term:          %v\n  campaigns (term raises): %v\n  leaders elected:       %v\n  needless step-downs:   %v; %d runs had one or more",
				nodes, m.name, *seedStartFlag, *seedStartFlag+uint64(*seedsFlag)-1, failed, maxTerm, campaigns, elected, needless, withNeedless)
			if failed > 0 {
				t.Errorf("%d runs failed", failed)
			}
		}
	}
}

// TestSnapshotsAreExercised guards the sweep against passing without doing
// anything: with compaction on, runs must take snapshots, send them to nodes
// that fell behind, move entries in chunks and crash nodes in the middle of it.
func TestSnapshotsAreExercised(t *testing.T) {
	var tot Stats
	for seed := uint64(1); seed <= 60; seed++ {
		r := Run(Config{Seed: seed, Nodes: 3, PreVote: true, CheckQuorum: true, SnapshotEvery: 8})
		if r.Violation != nil {
			t.Fatalf("seed %d: %v", seed, r.Violation)
		}
		tot.Snapshots += r.Stats.Snapshots
		tot.Installs += r.Stats.Installs
		tot.Chunks += r.Stats.Chunks
		tot.InstallCrashes += r.Stats.InstallCrashes
	}
	if tot.Snapshots == 0 || tot.Installs == 0 || tot.Chunks == 0 || tot.InstallCrashes == 0 {
		t.Fatalf("a snapshot path went unexercised in 60 seeds: %+v", tot)
	}
	t.Logf("60 seeds: %d snapshots, %d installs, %d chunks, %d crashes mid-install", tot.Snapshots, tot.Installs, tot.Chunks, tot.InstallCrashes)
}

// A follower that comes back far behind is sent what it lacks, not many copies
// of it. The check is on entries, because a replication protocol that sends
// everything many times still ends with identical logs.
func TestReturningFollowerIsSentEachEntryOnce(t *testing.T) {
	for _, nodes := range []int{3, 5} {
		for seed := uint64(1); seed <= 5; seed++ {
			r := Run(Config{Seed: seed, Nodes: nodes, Calm: true, OutageNode: nodes, OutageFrom: 2_000, OutageUntil: 20_000})
			if r.Violation != nil {
				t.Fatalf("seed %d: %v", seed, r.Violation)
			}
			for i, got := range r.Stats.EntriesDelivered {
				need := r.Stats.EntriesStored[i]
				if i == nodes-1 && need < 300 {
					t.Fatalf("seed %d: node %d stored only %d entries, too few to show anything", seed, i+1, need)
				}
				if got*10 > need*11 {
					t.Errorf("seed %d, %d nodes: node %d was delivered %d entries to store %d", seed, nodes, i+1, got, need)
				}
			}
			t.Logf("seed %d, %d nodes: delivered %v, stored %v", seed, nodes, r.Stats.EntriesDelivered, r.Stats.EntriesStored)
		}
	}
}
