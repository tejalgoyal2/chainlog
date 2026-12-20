package sim

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

var (
	seedsFlag     = flag.Int("seeds", 100, "how many seeds TestSeeds sweeps, per cluster size")
	seedStartFlag = flag.Uint64("seed-start", 1, "first seed of the sweep")
	nodesFlag     = flag.String("nodes", "3,5", "comma-separated cluster sizes to sweep")
	seedFlag      = flag.Uint64("seed", 0, "TestReplay: the seed to replay")
	traceFlag     = flag.String("trace-out", "", "TestReplay: write the full event trace to this file ('-' for stdout)")
)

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

func replayCmd(seed uint64, nodes int) string {
	return fmt.Sprintf("go test ./sim -run TestReplay -seed=%d -nodes=%d -v", seed, nodes)
}

// TestSeeds runs many seeds, each a fresh cluster under a different fault
// schedule, and fails with a replay command for every seed that breaks an
// invariant.
//
//	go test ./sim -run TestSeeds -seeds=2000
func TestSeeds(t *testing.T) {
	for _, n := range nodeSizes(t) {
		sweep(t, n)
	}
}

func sweep(t *testing.T, nodes int) {
	start := time.Now()
	seeds := *seedsFlag
	results := make([]Result, seeds)
	var wg sync.WaitGroup
	jobs := make(chan int)
	for w := 0; w < runtime.GOMAXPROCS(0); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				results[i] = Run(Config{Seed: *seedStartFlag + uint64(i), Nodes: nodes})
			}
		}()
	}
	for i := 0; i < seeds; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	var tot Stats
	failed := 0
	for _, r := range results {
		tot.Events += r.Stats.Events
		tot.MessagesSent += r.Stats.MessagesSent
		tot.DroppedRandom += r.Stats.DroppedRandom
		tot.DroppedPartiton += r.Stats.DroppedPartiton
		tot.DroppedNodeDown += r.Stats.DroppedNodeDown
		tot.Duplicated += r.Stats.Duplicated
		tot.Partitions += r.Stats.Partitions
		tot.Crashes += r.Stats.Crashes
		tot.LeaderElections += r.Stats.LeaderElections
		tot.CommandsSent += r.Stats.CommandsSent
		tot.CommandsAcked += r.Stats.CommandsAcked
		tot.LogLength += r.Stats.LogLength
		if r.Violation != nil {
			failed++
			if failed <= 5 {
				t.Errorf("seed %d (%d nodes): %v\n  replay: %s\n  last events:\n    %s",
					r.Seed, nodes, r.Violation, replayCmd(r.Seed, nodes), strings.Join(r.Tail[max(0, len(r.Tail)-12):], "    "))
			}
		}
	}
	t.Logf("%d nodes: %d seeds, %d failed, %v | %d events, %d msgs (%d dropped, %d partitioned, %d to crashed nodes, %d duplicated), %d partitions, %d crashes, %d elections, %d/%d commands acked, %d log entries committed",
		nodes, seeds, failed, time.Since(start).Round(time.Millisecond), tot.Events, tot.MessagesSent,
		tot.DroppedRandom, tot.DroppedPartiton, tot.DroppedNodeDown, tot.Duplicated,
		tot.Partitions, tot.Crashes, tot.LeaderElections, tot.CommandsAcked, tot.CommandsSent, tot.LogLength)
	if failed > 5 {
		t.Errorf("... and %d more failing seeds", failed-5)
	}
}

// TestReplay re-runs one seed, optionally dumping the whole trace.
//
//	go test ./sim -run TestReplay -seed=1234 -nodes=5 -v -trace-out=-
func TestReplay(t *testing.T) {
	if *seedFlag == 0 {
		t.Skip("pass -seed=N to replay a seed")
	}
	nodes := nodeSizes(t)[0]
	cfg := Config{Seed: *seedFlag, Nodes: nodes}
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
}

// TestDeterministicTrace is the property everything else rests on: one seed,
// one history. The full trace bytes (not only a hash) must match across runs.
func TestDeterministicTrace(t *testing.T) {
	for _, nodes := range []int{3, 5} {
		for _, seed := range []uint64{1, 2, 42, 20260101} {
			var a, b bytes.Buffer
			ra := Run(Config{Seed: seed, Nodes: nodes, Trace: &a})
			rb := Run(Config{Seed: seed, Nodes: nodes, Trace: &b})
			if ra.TraceHash != rb.TraceHash || !bytes.Equal(a.Bytes(), b.Bytes()) {
				t.Fatalf("seed %d, %d nodes: two runs produced different traces", seed, nodes)
			}
			if a.Len() == 0 || ra.Stats.Events < 1000 {
				t.Fatalf("seed %d: trace suspiciously small (%d bytes, %d events)", seed, a.Len(), ra.Stats.Events)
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

// TestGoldenTraces pins the trace hash of two seeds. The PRNG, the event order
// and the trace format are all defined in this repo, so these hashes must come
// out the same on every OS and architecture; a mismatch in CI means platform
// behaviour (map order, scheduling, formatting) leaked into a run. When the
// protocol or the simulator changes on purpose, the hashes change too: re-run,
// read the failure, and paste the new values.
func TestGoldenTraces(t *testing.T) {
	golden := []struct {
		seed  uint64
		nodes int
		hash  string
	}{
		{1, 3, "d89ce62bb3811e10213bbdfcd82f031384916d2f52a6f45e549929c904677443"},
		{1, 5, "67cc6c697fdaa0c6775c51bf6f3ce4a2657cc24e776293965527d821db9d726c"},
	}
	for _, g := range golden {
		r := Run(Config{Seed: g.seed, Nodes: g.nodes})
		if r.Violation != nil {
			t.Fatalf("seed %d: %v", g.seed, r.Violation)
		}
		if r.TraceHash != g.hash {
			t.Errorf("seed %d, %d nodes: trace hash %s, golden %s", g.seed, g.nodes, r.TraceHash, g.hash)
		}
	}
}

// A node whose persisted log was altered must refuse to come back up on it,
// and the refusal must point at the altered entry.
func TestTamperedDiskIsRefusedOnRestart(t *testing.T) {
	r := Run(Config{Seed: 7, Nodes: 3, TamperAt: 10_000, TamperNode: 2})
	if r.Violation == nil || r.Violation.Invariant != InvHashChain {
		t.Fatalf("want a hash-chain violation, got %v", r.Violation)
	}
	if !strings.Contains(r.Violation.Detail, "node 2 refused to restart") || !strings.Contains(r.Violation.Detail, "broken at index") {
		t.Fatalf("detail does not name the node and index: %s", r.Violation.Detail)
	}
}
