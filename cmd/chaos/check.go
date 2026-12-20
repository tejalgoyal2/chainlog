package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/tejalgoyal2/chainlog/lincheck"
	"github.com/tejalgoyal2/chainlog/node"
	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

// result collects what the final checks found. Anything in problems fails the
// run.
type result struct {
	problems []string

	nodesAgree         bool
	logLength          uint64
	acksChecked        int
	lostWrites         int
	extraEntries       uint64 // log entries that repeat a request already applied; they are marked, not applied
	appliedTwice       int
	verifyFailures     int
	chainRejects       uint64
	windows            int
	windowsOK          int
	windowsUnknown     int
	windowsIllegal     int
	fullChecked        bool
	fullResult         porcupine.CheckResult
	pendingOps         int
	portMismatches     int             // Status answers from a node other than the port's own: Docker, not chainlog
	logTerms           map[uint64]bool // the terms of the entries in the final log
	finalTerm          uint64          // the highest term any node reports after the run
	snapshotsTaken     int             // log compactions, counted from the nodes' logs, across restarts
	snapshotsInstalled int             // snapshots a node adopted from a leader
	installFailures    int             // snapshot transfers that failed or were refused
	snapshotIndexes    []uint64        // the index each node's Raft log starts after at the end
	failedWindowFiles  []string
}

func (r *result) problem(format string, args ...any) {
	r.problems = append(r.problems, fmt.Sprintf(format, args...))
}

// canon is the log all five nodes ended with, reduced to what the checks need.
type canon struct {
	hashAt  []raft.Hash       // hashAt[i] is the hash at index i+1
	jAt     []int32           // jAt[i] is how many history commands the log holds through index i+1
	digest  []raft.Hash       // digest[j] is the set digest of the first j history commands; digest[0] is empty
	effCmds []uint64          // history commands in log order
	first   map[seqKey]uint64 // first index of each (client id, seq)
}

type seqKey struct{ client, seq uint64 }

// converge waits until every node reports the same length and head hash on
// three polls in a row, which means replication has caught up and nothing is
// in flight.
func converge(ctx context.Context, cl *cluster, limit time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	stable := 0
	for ctx.Err() == nil {
		sts := cl.statuses(ctx, time.Second)
		ok := len(sts) == len(cl.nodes)
		for _, s := range sts {
			if s.Length != sts[0].Length || !bytes.Equal(s.HeadHash, sts[0].HeadHash) || s.Applied != s.Length {
				ok = false
			}
		}
		if ok {
			stable++
			if stable >= 3 {
				return nil
			}
		} else {
			stable = 0
		}
		sleepCtx(ctx, 300*time.Millisecond)
	}
	return fmt.Errorf("nodes did not converge within %v", limit)
}

// readLogs pages through every node's entries together, compares each to node
// 1's entry by entry (index, term, both hashes, payload), and builds the
// canonical summary from node 1's. clients maps a client id to the worker that
// owns it; ids not in it (the failover probe) are applied but not part of the
// history.
func readLogs(ctx context.Context, cl *cluster, clients map[uint64]int, res *result) (*canon, error) {
	if res.logTerms == nil {
		res.logTerms = map[uint64]bool{}
	}
	c := &canon{digest: []raft.Hash{{}}, first: map[seqKey]uint64{}}
	session := map[uint64]uint64{} // client id -> latest seq applied, as the state machine tracks it
	var extra uint64
	from := uint64(1)
	for {
		pages := make([][]*pb.Entry, len(cl.nodes))
		var wg sync.WaitGroup
		errs := make([]error, len(cl.nodes))
		for i, n := range cl.nodes {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r, err := n.client.Entries(ctx, &pb.EntriesRequest{FromIndex: from, Limit: node.MaxEntriesPerRead})
				if err != nil {
					errs[i] = err
					return
				}
				pages[i] = r.Entries
			}()
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				return nil, fmt.Errorf("entries from node %d: %w", i+1, err)
			}
		}
		if len(pages[0]) == 0 {
			for i := 1; i < len(pages); i++ {
				if len(pages[i]) != 0 {
					res.problem("node %d has entries past index %d that node 1 does not", i+1, from-1)
				}
			}
			break
		}
		for i := 1; i < len(pages); i++ {
			if len(pages[i]) != len(pages[0]) {
				res.problem("node %d returned %d entries from index %d, node 1 returned %d", i+1, len(pages[i]), from, len(pages[0]))
				continue
			}
			for j, e := range pages[i] {
				a := pages[0][j]
				if e.Index != a.Index || e.Term != a.Term || !bytes.Equal(e.Hash, a.Hash) || !bytes.Equal(e.PrevHash, a.PrevHash) || !bytes.Equal(e.Data, a.Data) {
					res.problem("node %d differs from node 1 at index %d", i+1, a.Index)
					break
				}
			}
		}
		for _, e := range pages[0] {
			res.logTerms[e.Term] = true
			if e.Index != uint64(len(c.hashAt))+1 {
				return nil, fmt.Errorf("node 1 skipped from index %d to %d", len(c.hashAt), e.Index)
			}
			var h raft.Hash
			copy(h[:], e.Hash)
			c.hashAt = append(c.hashAt, h)
			client, seq, data, ok := node.DecodePayload(e.Data)
			if ok && client != 0 {
				// The state machine's rule: a sequence number above the client's
				// latest takes effect, anything else repeats or is superseded.
				if seq > session[client] {
					session[client] = seq
					c.first[seqKey{client, seq}] = e.Index
					if w, mine := clients[client]; mine {
						if len(data) < 8 || binary.BigEndian.Uint64(data) != uint64(w+1)<<40|seq {
							res.problem("entry %d (client %d seq %d) carries the wrong command id", e.Index, w, seq)
						}
						cmd := uint64(w+1)<<40 | seq
						c.effCmds = append(c.effCmds, cmd)
						c.digest = append(c.digest, lincheck.SetDigest(c.digest[len(c.digest)-1], cmd))
					}
				} else {
					extra++
				}
			}
			c.jAt = append(c.jAt, int32(len(c.effCmds)))
		}
		from = pages[0][len(pages[0])-1].Index + 1
	}
	res.logLength = uint64(len(c.hashAt))
	res.extraEntries = extra
	return c, nil
}

// checkAcks finds every acknowledged append in the log: at the index and with
// the hash the acknowledgement named, and as the first appearance of its
// request. Every node's entries equal node 1's (readLogs), so this holds on
// every node.
func checkAcks(c *canon, clients map[uint64]int, ids []uint64, workers []*worker, fo *failoverProbe, res *result) {
	check := func(a ack, who string) {
		res.acksChecked++
		ok := a.index >= 1 && a.index <= uint64(len(c.hashAt)) && c.hashAt[a.index-1] == a.hash && c.first[seqKey{a.clientID, a.seq}] == a.index
		if !ok {
			res.lostWrites++
			if res.lostWrites <= 10 {
				res.problem("acknowledged append lost: %s seq %d, acknowledged at index %d", who, a.seq, a.index)
			}
		}
	}
	for i, w := range workers {
		for _, o := range w.ops {
			if o.kind == lincheck.Append && o.ret != lincheck.Pending {
				check(ack{clientID: ids[i], seq: o.seq, index: o.index, hash: o.hash}, fmt.Sprintf("client %d", i))
			}
		}
	}
	for _, a := range fo.acks {
		check(a, "failover probe")
	}
}

// checkNodes runs Verify on every node and compares each node's duplicate
// count with the log's own: a node that counted fewer repeats than the log
// holds applied some request twice.
func checkNodes(ctx context.Context, cl *cluster, res *result) {
	var dups []uint64
	for _, st := range cl.statuses(ctx, 5*time.Second) {
		v, err := st.node.client.Verify(ctx, &pb.VerifyRequest{})
		if err != nil || v.Tampered {
			res.verifyFailures++
			res.problem("verify failed on node %d: %v %v", st.node.id, v, err)
		}
		res.chainRejects += st.ChainRejects
		dups = append(dups, st.Duplicates)
		if st.Duplicates < res.extraEntries {
			res.appliedTwice += int(res.extraEntries - st.Duplicates)
			res.problem("node %d counts %d duplicates but its log repeats %d requests", st.node.id, st.Duplicates, res.extraEntries)
		}
	}
	if len(dups) != len(cl.nodes) {
		res.problem("only %d of %d nodes answered Status for the final checks", len(dups), len(cl.nodes))
	}
	if len(dups) > 0 && !slices.Equal(dups, slices.Repeat(dups[:1], len(dups))) {
		res.problem("nodes disagree on the duplicate count: %v", dups)
	}
	if res.chainRejects > 0 {
		res.problem("%d spurious hash-chain rejections between honest nodes", res.chainRejects)
	}
}

// histories builds the checkable history from the workers' operations and
// the canonical log. Reads are translated from the log's own (length, head
// hash) into the model's (commands, digest): the head hash must be the hash at
// that length in the final log, which is the check that a read saw a prefix of
// the one log everyone ended with, and the count and digest then come from the
// commands in that prefix.
type windowOps struct {
	start lincheck.Start
	ops   []lincheck.Op
}

func buildWindows(c *canon, workers []*worker, epochs int, res *result) []windowOps {
	// epoch of every history command, so the log's order can be compared with
	// the order the clients saw.
	epochOf := map[uint64]int{}
	for _, w := range workers {
		for _, o := range w.ops {
			if o.kind == lincheck.Append {
				epochOf[o.cmd] = o.epoch
			}
		}
	}
	opOf := map[uint64]*op{}
	for _, w := range workers {
		for i := range w.ops {
			if w.ops[i].kind == lincheck.Append {
				opOf[w.ops[i].cmd] = &w.ops[i]
			}
		}
	}
	// The set model used below ignores the order of appends, so check it here:
	// if X precedes Y in the log, Y must not have returned before X was
	// invoked. The scan runs from the end of the log and keeps the earliest
	// return among the appends after the current one. Together with the
	// per-window Porcupine runs this is equivalent to checking the ordered
	// model: see checkWindows.
	minRet := lincheck.Pending
	for i := len(c.effCmds) - 1; i >= 0; i-- {
		o, ok := opOf[c.effCmds[i]]
		if !ok {
			continue
		}
		if minRet < o.call {
			res.problem("real-time order violated: an append returned at %dns, before command %d (invoked at %dns) which precedes it in the log", minRet, o.cmd, o.call)
		}
		minRet = min(minRet, o.ret)
	}
	counts := make([]int, epochs) // counts[k]: commands whose epoch is <= k
	effective := map[uint64]bool{}
	for _, cmd := range c.effCmds {
		e, ok := epochOf[cmd]
		if !ok {
			res.problem("the log holds command %d that no client issued", cmd)
			continue
		}
		effective[cmd] = true
		for k := e; k < epochs; k++ {
			counts[k]++
		}
	}
	ws := make([]windowOps, epochs)
	for k := range ws {
		n := 0
		if k > 0 {
			n = counts[k-1]
		}
		ws[k].start = lincheck.Start{Length: n, Head: c.digest[n], Unordered: true}
	}
	for _, w := range workers {
		for _, o := range w.ops {
			lo := lincheck.Op{Client: o.client, Kind: o.kind, Cmd: o.cmd, Call: o.call, Return: o.ret}
			switch o.kind {
			case lincheck.Append:
				if o.ret == lincheck.Pending {
					res.pendingOps++
					if !effective[o.cmd] {
						continue // may be left out of any linearization
					}
				}
			case lincheck.Read:
				if o.ret == lincheck.Pending {
					continue
				}
				L := o.length
				switch {
				case L > uint64(len(c.hashAt)):
					res.problem("a read returned length %d, longer than the final log (%d)", L, len(c.hashAt))
					lo.Length = -1
				case L == 0 && o.head != (raft.Hash{}), L > 0 && c.hashAt[L-1] != o.head:
					res.problem("a read at length %d returned a head hash that is not in the final log", L)
					lo.Length = -1
				case L == 0:
				default:
					j := int(c.jAt[L-1])
					lo.Length, lo.Head = j, c.digest[j]
				}
			}
			ws[o.epoch].ops = append(ws[o.epoch].ops, lo)
		}
	}
	// A read taken at the quiet point that ends each window would see exactly
	// the commands of the windows so far, so add it. It pins the order the
	// window's appends took, which the next window's start state relies on.
	for k := range ws[:epochs-1] {
		hi := int64(0)
		for _, o := range ws[k].ops {
			if o.Return != lincheck.Pending {
				hi = max(hi, o.Return)
			}
		}
		n := counts[k]
		ws[k].ops = append(ws[k].ops, lincheck.Op{Client: -1, Kind: lincheck.Read, Call: hi + 1, Return: hi + 2, Length: n, Head: c.digest[n]})
	}
	return ws
}

// checkWindows runs Porcupine on each window in parallel.
//
// Why the set model. With 32 clients in flight, Porcupine on the ordered model
// (the one the simulator uses) did not finish a window of 11,000 operations in
// two minutes, because every order of the concurrent appends is a different
// state. The set model merges them. What it gives up is checking that appends
// took effect in an order real time allows, so buildWindows checks that
// directly against the final log, in one pass. The two together are equivalent
// to the ordered model for histories whose reads all name a prefix of the final
// log, which buildWindows also requires: take any linearization the set model
// accepts and put the appends between each pair of consecutive reads into log
// order. Those appends are exactly the log's next entries, because each read
// pins the set to a prefix of the log, and the log order never contradicts real
// time, so the result is a valid linearization of the ordered model.
//
// Why cutting the history is sound. The driver holds all clients at a gate
// every few seconds: the gate waits for every operation in flight and starts
// the next epoch only then. At such an instant no operation spans it, so in
// any linearization every operation before it comes first and the state at the
// instant is the same as the state after replaying that prefix. Each window is
// therefore checked from the state the previous one ended in, with a read
// added at the end that must see exactly that state. The history is
// linearizable if and only if every window is. The state at each cut comes
// from the final log, which is the log the reads were served from, so a window
// whose state were wrong would fail its own reads.
func checkWindows(ws []windowOps, timeout time.Duration, outDir string, res *result) {
	res.windows = len(ws)
	verdicts := make([]porcupine.CheckResult, len(ws))
	var wg sync.WaitGroup
	sem := make(chan struct{}, max(1, runtime.NumCPU()-2))
	for k := range ws {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			t0 := time.Now()
			verdicts[k] = lincheck.CheckFrom(ws[k].start, ws[k].ops, timeout)
			if d := time.Since(t0); d > 5*time.Second {
				fmt.Fprintf(os.Stderr, "  window %d: %d operations took %v (%v)\n", k, len(ws[k].ops), d.Round(time.Millisecond), verdicts[k])
			}
		}()
	}
	wg.Wait()
	for k, v := range verdicts {
		switch v {
		case porcupine.Ok:
			res.windowsOK++
		case porcupine.Unknown:
			res.windowsUnknown++
			res.problem("window %d (%d operations): Porcupine timed out after %v", k, len(ws[k].ops), timeout)
		default:
			res.windowsIllegal++
			res.problem("window %d (%d operations): not linearizable", k, len(ws[k].ops))
			name := filepath.Join(outDir, fmt.Sprintf("porcupine-window-%d.html", k))
			if f, err := os.Create(name); err == nil {
				if err := lincheck.VisualizeFrom(ws[k].start, ws[k].ops, f); err != nil {
					fmt.Fprintln(os.Stderr, "visualize:", err)
				}
				f.Close()
				res.failedWindowFiles = append(res.failedWindowFiles, name)
			}
		}
	}
}

// checkFull checks the whole history in one piece, when it is small enough
// that Porcupine's memory (one bitset of the history's length per cached
// state) stays reasonable.
func checkFull(ws []windowOps, timeout time.Duration, res *result) {
	var all []lincheck.Op
	for _, w := range ws {
		for _, o := range w.ops {
			if o.Client >= 0 { // leave out the added end-of-window reads
				all = append(all, o)
			}
		}
	}
	res.fullChecked = true
	res.fullResult = lincheck.CheckFrom(lincheck.Start{Unordered: true}, all, timeout)
	if res.fullResult != porcupine.Ok {
		res.problem("full-history check: %v", res.fullResult)
	}
}

// countSnapshots counts, from each container's log, how many snapshots the node
// took and installed. The nodes' own counters start again at zero when a node
// is killed, but a container's log keeps everything it printed since it was
// created, across restarts. It also records where each node's Raft log starts
// at the end, which is above zero only if compaction ran.
func countSnapshots(ctx context.Context, cl *cluster, res *result) {
	for _, n := range cl.nodes {
		out, err := docker(ctx, "logs", n.container)
		if err != nil {
			res.problem("reading the log of node %d: %v", n.id, err)
			continue
		}
		for _, line := range strings.Split(out, "\n") {
			switch {
			case strings.Contains(line, "msg=snapshot "):
				res.snapshotsTaken++
			case strings.Contains(line, `msg="snapshot installed"`):
				res.snapshotsInstalled++
			case strings.Contains(line, `msg="snapshot transfer failed"`), strings.Contains(line, "refusing the snapshot"):
				res.installFailures++
			}
		}
	}
	for _, st := range cl.statuses(ctx, 2*time.Second) {
		res.snapshotIndexes = append(res.snapshotIndexes, st.SnapshotIndex)
	}
}
