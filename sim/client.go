package sim

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/tejalgoyal2/chainlog/raft"
)

// The client model. Simulated clients sit outside the cluster: they reach any
// node directly, and the faults that cut nodes off from each other do not cut
// clients off from nodes. That is what makes reads worth checking, because a
// client can still talk to a leader the rest of the cluster has replaced.
//
// A client runs one operation at a time, either Append(payload) or Read(), and
// makes one or more attempts at it. An attempt is a request to one node plus a
// timeout, and ends in one of three ways:
//
//   - The node answers. An Append is answered once its entry is applied on
//     that node; a Read once the node has confirmed leadership (ReadIndex) and
//     applied through the read index. The attempt, and so the operation,
//     returned at that moment, which is what goes into the history.
//   - The node refuses (not the leader, or down) or abandons the request (it
//     lost leadership before confirming a read). The request had no effect, so
//     it is not in the history, and the client tries another node.
//   - Nothing comes back before the timeout. An Append may or may not have been
//     applied, now or later: the history records it as invoked and never
//     returned. A Read has no effect either way and is dropped. The client
//     tries again on a different node, as a new attempt with a new command id,
//     so a timed-out Append that did commit can appear twice in the log.
const (
	numClients  = 3
	maxAttempts = 5
	reqDelayMin = 1 // client <-> node latency, virtual ms, each way
	reqDelayMax = 6
)

// OpKind is the kind of a client operation.
type OpKind uint8

// Client operations.
const (
	OpAppend OpKind = iota + 1
	OpRead
)

// Pending is the return time of an operation whose outcome the client never
// learned.
const Pending = Time(1<<62 - 1)

// Op is one completed or pending client operation in the history.
type Op struct {
	Client int
	Kind   OpKind
	Cmd    uint64 // OpAppend: the command id, unique per attempt

	// Call and Return are virtual milliseconds. CallSeq and ReturnSeq are the
	// numbers of the simulator events at which the client invoked and heard the
	// answer. Several events share a millisecond, and the event number is the
	// true order, so the linearizability check uses it.
	Call, Return       Time
	CallSeq, ReturnSeq int

	// OpRead: the committed prefix the read saw. Length counts the client
	// commands in it, and Head is the digest chained over their ids.
	Length int
	Head   raft.Hash
}

// IsPending reports whether the client never saw this operation return.
func (o Op) IsPending() bool { return o.Return == Pending }

type client struct {
	kind     OpKind
	attempts int // attempts made at the current operation; 0 between operations
	hint     int // node believed to lead, -1 if unknown
	avoid    int // node that just timed out, -1 if none
	cur      int // outstanding request, -1 if none
}

// clientReq is one attempt by one client.
type clientReq struct {
	client  int
	kind    OpKind
	cmd     uint64
	node    int
	call    Time
	callSeq int
	done    bool // answered or timed out; a later answer is ignored
}

// reply is what a node tells a client.
type reply struct {
	ok     bool
	maybe  bool // not ok, yet the command may still be committed (its slot was taken by another entry)
	leader int  // not ok: the node's idea of the leader, 0 if none
	length int  // ok, read
	head   raft.Hash
}

type proposal struct {
	req         int
	index, term uint64
}

type pendingRead struct {
	req   int
	index uint64 // the read index; 0 until the node confirms leadership
}

// chainDigest extends the digest of a command prefix by one command id. The
// sequential model in linearize.go uses the same function, so a read that saw
// the right commands in the right order, and only those, returns the digest the
// model expects.
func chainDigest(prev raft.Hash, cmd uint64) raft.Hash {
	var b [32 + 8]byte
	copy(b[:], prev[:])
	binary.BigEndian.PutUint64(b[32:], cmd)
	return sha256.Sum256(b[:])
}

func (c *cluster) newCmd() uint64 {
	c.cmds = append(c.cmds, cmdState{submitted: true})
	c.stats.CommandsSent++
	return uint64(len(c.cmds))
}

func (c *cluster) latency() Time { return Time(c.clientRng.Range(reqDelayMin, reqDelayMax)) }

// onClient makes client k's next attempt, starting a new operation if the last
// one is finished.
func (c *cluster) onClient(k int) {
	cl := &c.clients[k]
	if cl.attempts == 0 {
		if c.now >= c.stopAt {
			return
		}
		cl.kind = OpRead
		if c.clientRng.Chance(550) {
			cl.kind = OpAppend
		}
	}
	cl.attempts++
	target := cl.hint
	if target < 0 || c.clientRng.Chance(150) {
		target = c.clientRng.Intn(len(c.nodes))
	}
	if target == cl.avoid {
		target = (target + 1 + c.clientRng.Intn(len(c.nodes)-1)) % len(c.nodes)
	}
	cl.avoid = -1
	r := clientReq{client: k, kind: cl.kind, node: target, call: c.now, callSeq: c.events}
	if r.kind == OpAppend {
		r.cmd = c.newCmd()
	}
	id := len(c.reqs)
	c.reqs = append(c.reqs, r)
	cl.cur = id
	c.tr.printf(c.now, "client %d %s attempt %d -> n%d req=%d cmd=%d", k, kindName(r.kind), cl.attempts, target+1, id, r.cmd)
	c.push(event{at: c.now + c.latency(), kind: evRequest, req: id})
	c.push(event{at: c.now + Time(c.clientRng.Range(1000, 2000)), kind: evTimeout, req: id})
}

func kindName(k OpKind) string {
	if k == OpAppend {
		return "append"
	}
	return "read"
}

// batchPM is the chance, in permille, that a leader holds a proposal back to
// batch it with the ones that follow.
const batchPM = 300

// onRequest runs when a client request reaches its node.
func (c *cluster) onRequest(id int) {
	r := &c.reqs[id]
	n := c.nodes[r.node]
	if !n.up {
		c.answer(id, reply{}) // connection refused
		return
	}
	switch r.kind {
	case OpAppend:
		idx, term, err := n.node.Propose(makeCmd(r.cmd, c.clientRng.Intn(13)))
		if err != nil {
			c.answer(id, reply{leader: int(n.node.Status().Leader)})
			return
		}
		n.props = append(n.props, proposal{req: id, index: idx, term: term})
		c.maybeCrashSoon(r.node, c.crashOnProposePM, 15, 0)
		if c.batchRng.Chance(batchPM) {
			// Hold the proposal back a moment, as a host does while it drains
			// its queue. Requests that reach the node meanwhile are proposed
			// before the next Ready, so raft sends one AppendEntries per peer
			// for all of them. A crash in the window loses them unsaved.
			c.push(event{at: c.now + Time(c.batchRng.Range(1, 20)), kind: evSettle, node: r.node, epoch: n.epoch})
			return
		}
	case OpRead:
		if err := n.node.ReadIndex(readCtx(id)); err != nil {
			c.answer(id, reply{leader: int(n.node.Status().Leader)})
			return
		}
		n.reads = append(n.reads, pendingRead{req: id})
	}
	c.settle(r.node)
}

func readCtx(req int) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(req))
	return b[:]
}

// readConfirmed records the read index the node produced for a read, so
// serveReads can answer once the node has applied that far.
func (c *cluster) readConfirmed(i int, rs raft.ReadState) {
	n := c.nodes[i]
	req := int(binary.BigEndian.Uint64(rs.Ctx))
	for k := range n.reads {
		if n.reads[k].req == req {
			n.reads[k].index = rs.Index
			return
		}
	}
}

// serveReads answers every confirmed read whose read index has been applied.
// The answer is the state at that point, which is at least as new as the index.
func (c *cluster) serveReads(i int) {
	n := c.nodes[i]
	keep := n.reads[:0]
	for _, pr := range n.reads {
		if pr.index != 0 && n.applied >= pr.index {
			c.answer(pr.req, reply{ok: true, length: n.cn, head: n.cd})
		} else {
			keep = append(keep, pr)
		}
	}
	n.reads = keep
}

// failUnconfirmedReads tells clients of reads this node can no longer confirm.
// A read already confirmed stays: its leadership check passed.
func (c *cluster) failUnconfirmedReads(i int) {
	n := c.nodes[i]
	keep := n.reads[:0]
	for _, pr := range n.reads {
		if pr.index == 0 {
			c.answer(pr.req, reply{leader: int(n.node.Status().Leader)})
		} else {
			keep = append(keep, pr)
		}
	}
	n.reads = keep
}

// answerProposal answers the append that proposed the entry just applied on
// node i. If another entry took the slot, the proposal was overwritten: it did
// not commit through this slot, which the client cannot tell from a timeout.
func (c *cluster) answerProposal(i int, e raft.Entry) {
	n := c.nodes[i]
	for k, p := range n.props {
		if p.index != e.Index {
			continue
		}
		c.answer(p.req, reply{ok: p.term == e.Term, maybe: p.term != e.Term})
		n.props = append(n.props[:k], n.props[k+1:]...)
		return
	}
}

// answer sends a node's reply to the client, after the network latency.
func (c *cluster) answer(req int, rep reply) {
	c.push(event{at: c.now + c.latency(), kind: evReply, req: req, rep: rep})
}

func (c *cluster) onReply(id int, rep reply) {
	r := &c.reqs[id]
	if r.done {
		return // the client gave up on this attempt already
	}
	r.done = true
	cl := &c.clients[r.client]
	cl.cur = -1
	switch {
	case rep.ok:
		op := Op{Client: r.client, Kind: r.kind, Cmd: r.cmd, Call: r.call, CallSeq: r.callSeq, Return: c.now, ReturnSeq: c.events}
		if r.kind == OpRead {
			op.Length, op.Head = rep.length, rep.head
		}
		c.hist = append(c.hist, op)
		cl.hint = r.node
		c.finish(r.client)
	case rep.maybe:
		c.recordPending(r)
		c.retry(r.client, r.node, rep.leader)
	default:
		c.retry(r.client, r.node, rep.leader)
	}
}

func (c *cluster) onTimeout(id int) {
	r := &c.reqs[id]
	if r.done {
		return
	}
	r.done = true
	c.clients[r.client].cur = -1
	c.tr.printf(c.now, "client %d timed out req=%d", r.client, id)
	c.recordPending(r)
	c.clients[r.client].avoid = r.node
	c.retry(r.client, r.node, 0)
}

// recordPending puts an attempt whose outcome is unknown into the history as an
// operation that never returned. Only appends matter: a read that got no
// answer changed nothing.
func (c *cluster) recordPending(r *clientReq) {
	if r.kind != OpAppend {
		return
	}
	c.hist = append(c.hist, Op{Client: r.client, Kind: OpAppend, Cmd: r.cmd, Call: r.call, CallSeq: r.callSeq, Return: Pending})
}

// retry makes the client try its operation again, on the node the refusing node
// named as leader if it did, else anywhere, or gives up after maxAttempts.
func (c *cluster) retry(k, from, leader int) {
	cl := &c.clients[k]
	if leader > 0 && leader-1 != from {
		cl.hint = leader - 1
	} else {
		cl.hint = -1
	}
	if cl.attempts >= maxAttempts {
		c.finish(k)
		return
	}
	c.push(event{at: c.now + Time(c.clientRng.Range(10, 60)), kind: evClient, node: k})
}

// finish ends the client's operation and schedules the next one.
func (c *cluster) finish(k int) {
	c.clients[k].attempts = 0
	c.push(event{at: c.now + Time(c.clientRng.Range(30, 120)), kind: evClient, node: k})
}

// closeHistory finishes the history when the run ends. Appends still waiting
// for an answer are pending too.
//
// A pending append that was never applied on any node had no effect: no read
// can have seen it, because a read sees only applied commands. Porcupine is
// free to leave a pending operation out, so dropping these changes no verdict,
// and it matters for speed: each pending operation stays concurrent with every
// later one, and a few dozen make the search explode. A pending append that was
// applied somewhere stays, because the model must place it. A read that saw an
// append that is not here would still be reported, since the model would have
// no append to account for it.
func (c *cluster) closeHistory() {
	for i := range c.reqs {
		if r := &c.reqs[i]; !r.done {
			c.recordPending(r)
		}
	}
	kept := c.hist[:0]
	for _, op := range c.hist {
		if op.IsPending() {
			c.stats.TimedOutAppends++
			if !c.cmds[op.Cmd-1].acked { // acked: applied on some node
				continue
			}
			c.stats.PendingOps++
		}
		kept = append(kept, op)
	}
	c.hist = kept
	c.stats.Ops = len(c.hist)
}
