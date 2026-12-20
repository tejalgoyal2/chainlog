// Command chaos runs a fault test against a real chainlog cluster: five
// chainlogd processes in Docker, concurrent clients appending and reading, and
// faults injected through the docker CLI (SIGKILL, pause, network
// disconnect). When the faults stop it heals everything, waits for the nodes
// to agree, and checks what the clients were told against what the nodes hold.
//
//	docker compose up -d --build
//	go run ./cmd/chaos --duration 10m
//
// or let it start a fresh cluster itself:
//
//	go run ./cmd/chaos --up --duration 10m
//
// The checks are listed in the README. A failing run keeps its history, its
// fault log and Porcupine's HTML view in --out.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/tejalgoyal2/chainlog/lincheck"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(2)
	}
}

func run() error {
	var (
		duration   = flag.Duration("duration", 10*time.Minute, "how long clients run and faults are injected")
		clients    = flag.Int("clients", 8, "concurrent clients; Porcupine's cost grows steeply with this")
		seed       = flag.Uint64("seed", 0, "seed for the fault schedule and the workload mix (0: pick one and print it)")
		appendFrac = flag.Float64("append-fraction", 0.5, "fraction of operations that are appends; the rest are reads")
		up         = flag.Bool("up", false, "start a fresh cluster first: docker compose down -v, then up -d --build")
		project    = flag.String("project", "chainlog", "docker compose project name")
		out        = flag.String("out", "chaos-out", "directory for this run's files")
		barrier    = flag.Duration("barrier", time.Second, "interval between the quiet points at which the history is cut for checking")
		linTimeout = flag.Duration("lin-timeout", 2*time.Minute, "Porcupine time limit per window")
		fullMax    = flag.Int("full-max", 30000, "also check the whole history in one piece if it has at most this many operations")
		settle     = flag.Duration("settle", 2*time.Minute, "how long to wait for the nodes to agree after healing")
		noFaults   = flag.Bool("no-faults", false, "run the workload and the checks without injecting faults")
	)
	flag.Parse()
	if *seed == 0 {
		*seed = uint64(time.Now().UnixNano())
	}

	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *up {
		fmt.Println("starting a fresh cluster")
		if tmp, err := newCluster(*project, 5); err == nil {
			tmp.removeSplitNetworks(root) // left by a run that was killed
			tmp.close()
		}
		docker(root, "compose", "-p", *project, "down", "-v") //nolint:errcheck // nothing to remove is fine
		if o, err := docker(root, "compose", "-p", *project, "up", "-d", "--build"); err != nil {
			return fmt.Errorf("compose up: %w\n%s", err, o)
		}
	}
	cl, err := newCluster(*project, 5)
	if err != nil {
		return err
	}
	defer cl.close()
	// Whatever happens, leave the cluster whole.
	defer func() {
		hctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cl.healAll(hctx)
	}()

	if err := waitLeader(root, cl, time.Minute); err != nil {
		return fmt.Errorf("cluster is not up (run docker compose up -d, or pass --up): %w", err)
	}

	runDir := filepath.Join(*out, time.Now().Format("20060102-150405")+fmt.Sprintf("-seed%d", *seed))
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return err
	}
	ff, err := os.Create(filepath.Join(runDir, "faults.log"))
	if err != nil {
		return err
	}
	defer ff.Close()

	clk := clock{t0: time.Now()}
	flog := &faultLog{f: ff, clk: clk}
	fo := newFailoverProbe(cl, clk)
	cl.note = flog.logf
	fmt.Printf("seed %d, %d clients, %v, output in %s\n", *seed, *clients, *duration, runDir)

	// Workers.
	g := &gate{}
	st := &stats{}
	workCtx, stopWork := context.WithCancel(context.Background())
	defer stopWork()
	workers := make([]*worker, *clients)
	ids := make([]uint64, *clients)
	idToWorker := map[uint64]int{}
	var wwg sync.WaitGroup
	for i := range workers {
		ids[i] = randomClientID()
		idToWorker[ids[i]] = i
		workers[i] = &worker{idx: i, clientID: ids[i], cl: cl, clk: clk, gate: g, appendP: *appendFrac, stats: st,
			rng: rand.New(rand.NewPCG(*seed, uint64(i)+1))}
		wwg.Add(1)
		go func() { defer wwg.Done(); workers[i].run(workCtx) }()
	}

	// Quiet points.
	barCtx, stopBar := context.WithCancel(context.Background())
	var bwg sync.WaitGroup
	bwg.Add(1)
	go func() {
		defer bwg.Done()
		for sleepCtx(barCtx, *barrier) {
			g.quiesce(func() {})
		}
	}()

	// Terms.
	tw := newTermWatcher(cl, 100*time.Millisecond)
	twCtx, stopTW := context.WithCancel(context.Background())
	var twg sync.WaitGroup
	twg.Add(1)
	go func() { defer twg.Done(); tw.run(twCtx) }()

	// Faults.
	nemCtx, stopNem := context.WithTimeout(root, *duration)
	defer stopNem()
	nem := newNemesis(cl, flog, clk, *seed, fo)
	var nwg sync.WaitGroup
	nwg.Add(1)
	go func() {
		defer nwg.Done()
		if *noFaults {
			<-nemCtx.Done()
			return
		}
		nem.run(nemCtx)
	}()

	// Progress.
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				flog.mu.Lock()
				k, p, i, s := flog.kills, flog.pauses, flog.isolations, flog.splits
				flog.mu.Unlock()
				fmt.Printf("  %5.0fs  appends %d  reads %d  kills %d  pauses %d  isolations %d  splits %d\n",
					float64(clk.now())/1e9, st.appends.Load(), st.reads.Load(), k, p, i, s)
			case <-nemCtx.Done():
				return
			}
		}
	}()

	nwg.Wait()
	workDuration := time.Duration(clk.now())
	fmt.Println("faults stopped; healing")
	flog.logf("END of fault injection; healing everything")
	hctx, hcancel := context.WithTimeout(context.Background(), time.Minute)
	cl.healAll(hctx)
	hcancel()
	// Workers finish what they have in flight now that the cluster is whole.
	stopBar()
	bwg.Wait()
	stopWork()
	wwg.Wait()
	fmt.Println("clients stopped; waiting for the nodes to agree")
	stopTW()
	twg.Wait()

	cctx := context.Background()
	res := &result{logTerms: map[uint64]bool{}}
	if err := converge(cctx, cl, *settle); err != nil {
		res.problem("%v", err)
	}
	res.nodesAgree = len(res.problems) == 0

	for _, st := range cl.statuses(cctx, 2*time.Second) {
		res.finalTerm = max(res.finalTerm, st.Term)
	}

	for i, w := range workers {
		for _, a := range w.anomaly {
			res.problem("client %d: %s", i, a)
		}
	}
	// The failover probe is not in the map: its entries are applied and checked
	// for loss, but they are not part of the history.
	clientIDs := idToWorker

	c, err := readLogs(cctx, cl, clientIDs, res)
	if err != nil {
		res.problem("reading the logs: %v", err)
	}
	res.portMismatches = int(cl.mismatches.Load())
	var ws []windowOps
	if c != nil {
		checkAcks(c, clientIDs, ids, workers, fo, res)
		checkNodes(cctx, cl, res)
		countSnapshots(cctx, cl, res)
		epochs := int(g.epoch.Load()) + 1
		ws = buildWindows(c, workers, epochs, res)
		checkWindows(ws, *linTimeout, runDir, res)
		total := 0
		for _, w := range ws {
			total += len(w.ops)
		}
		if total <= *fullMax {
			checkFull(ws, 10*time.Minute, res)
		}
	}

	sum := summarize(*seed, workDuration, workers, st, flog, fo, tw, res, ws)
	fmt.Print(sum.text())
	js, _ := json.MarshalIndent(sum, "", "  ")
	os.WriteFile(filepath.Join(runDir, "summary.json"), js, 0o644) //nolint:errcheck // best effort
	os.WriteFile(filepath.Join(runDir, "summary.txt"), []byte(sum.text()), 0o644)

	if len(res.problems) > 0 {
		saveHistory(runDir, workers, ids)
		if c != nil && !hasHTML(res) {
			saveFullHTML(runDir, ws)
		}
		fmt.Printf("FAILED. History, fault log and Porcupine views are in %s\n", runDir)
		os.Exit(1)
	}
	fmt.Println("PASSED")
	return nil
}

func hasHTML(r *result) bool { return len(r.failedWindowFiles) > 0 }

// saveFullHTML writes Porcupine's view of the history for failures that no
// single window explains.
func saveFullHTML(dir string, ws []windowOps) {
	var all []lincheck.Op
	for _, w := range ws {
		all = append(all, w.ops...)
	}
	if len(all) > 20000 {
		all = all[:20000] // the view of a larger history is too big to open
	}
	f, err := os.Create(filepath.Join(dir, "porcupine-history.html"))
	if err != nil {
		return
	}
	defer f.Close()
	lincheck.VisualizeFrom(lincheck.Start{Unordered: true}, all, f) //nolint:errcheck // best effort
}

// saveHistory writes every operation as one JSON line.
func saveHistory(dir string, workers []*worker, ids []uint64) {
	f, err := os.Create(filepath.Join(dir, "history.jsonl"))
	if err != nil {
		return
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, w := range workers {
		for _, o := range w.ops {
			kind := "append"
			if o.kind == lincheck.Read {
				kind = "read"
			}
			enc.Encode(map[string]any{ //nolint:errcheck
				"client": o.client, "client_id": ids[o.client], "kind": kind, "seq": o.seq, "cmd": o.cmd,
				"call_ns": o.call, "return_ns": o.ret, "pending": o.ret == lincheck.Pending, "epoch": o.epoch,
				"index": o.index, "hash": fmt.Sprintf("%x", o.hash[:]), "duplicate": o.dup,
				"length": o.length, "head": fmt.Sprintf("%x", o.head[:]),
			})
		}
	}
}

// waitLeader waits until some node reports itself leader.
func waitLeader(ctx context.Context, cl *cluster, limit time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for ctx.Err() == nil {
		if cl.leader(ctx) != nil {
			return nil
		}
		sleepCtx(ctx, 300*time.Millisecond)
	}
	return fmt.Errorf("no leader within %v", limit)
}
