package sim

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/tejalgoyal2/chainlog/raft"
)

// Config describes one simulated run.
type Config struct {
	Seed  uint64
	Nodes int // cluster size, typically 3 or 5

	// PreVote and CheckQuorum are passed to every node's raft.Config.
	PreVote     bool
	CheckQuorum bool

	// SnapshotEvery makes every node compact its log once this many entries sit
	// between its snapshot and its applied index, keeping the entries it
	// compacted in its audit store. Zero never compacts.
	SnapshotEvery int

	// ChaosFor is how long faults are injected (virtual ms). SettleFor is the
	// longest the cluster may take to converge after the faults stop.
	// Zero values pick defaults.
	ChaosFor  Time
	SettleFor Time

	// Trace, if set, receives the full event trace as it is produced.
	Trace io.Writer

	// TamperAt, if non-zero, flips one byte of a payload in the middle of node
	// TamperNode's (1-based) persisted log at that time and reboots the node,
	// to show that a corrupted log is refused instead of served. A run with
	// this set is expected to fail with a hash-chain violation.
	TamperAt   Time
	TamperNode int

	// Calm runs the workload with no injected faults.
	Calm bool
	// OutageNode, if non-zero, stops that node (1-based) at OutageFrom and
	// starts it again at OutageUntil, to show what it costs to bring a node
	// that fell behind up to date.
	OutageNode              int
	OutageFrom, OutageUntil Time
}

func (c Config) withDefaults() Config {
	if c.ChaosFor == 0 {
		c.ChaosFor = 30_000
	}
	if c.SettleFor == 0 {
		c.SettleFor = 30_000
	}
	return c
}

// Stats counts what a run actually exercised, so a green result can be read as
// "survived this much" instead of "nothing happened".
type Stats struct {
	Events          int
	MessagesSent    int
	Delivered       int
	DroppedRandom   int
	DroppedPartiton int
	DroppedNodeDown int
	Duplicated      int
	BatchedReadies  int // Readies in which a leader saved two or more entries at once
	Partitions      int
	Crashes         int
	LeaderElections int
	MaxTerm         uint64
	Campaigns       int // times a node became a candidate, which is each time a node raised its own term
	NeedlessDeposed int // a leader stopped leading while it could reach a majority and no leader of a newer term existed
	CommandsSent    int // append attempts, including retries
	CommandsAcked   int // commands applied somewhere
	Ops             int // client operations in the history
	TimedOutAppends int // append attempts whose outcome the client never learned
	PendingOps      int // of those, the ones that were applied (they stay in the history, unreturned)
	LogLength       int // committed entries at the end, including no-ops
	Snapshots       int // log compactions taken, across nodes
	Installs        int // snapshots a node adopted from a leader
	Chunks          int // chunks of store entries a node appended while installing
	InstallCrashes  int // crashes of a node that was in the middle of installing
	// By node, index 0 is node 1. EntriesDelivered counts the entries in every
	// AppendEntries that reached the node while it was up, duplicates included;
	// EntriesStored counts those it had to write to its log, which is what it
	// needed. A leader's own appends are in neither.
	EntriesDelivered []int
	EntriesStored    []int
}

// Result is the outcome of one run.
type Result struct {
	Seed      uint64
	Nodes     int
	TraceHash string
	Stats     Stats
	EndTime   Time
	Violation *Violation // nil if every invariant held
	// History is what the clients saw, in virtual time. Check it with
	// CheckLinearizable.
	History []Op
	Tail    []string // last trace lines, to read around a failure
}

const (
	tickMS        = 10 // base virtual ms per raft tick
	electionTicks = 10
	heartbeatTick = 2
	maxEvents     = 4_000_000
	fullCheckEach = 128 // events between full-log comparisons
)

type simNode struct {
	id        raft.ID
	rng       *Rand
	tickEvery Time // each node's clock runs a little fast or slow
	up        bool
	epoch     int
	node      *raft.Node

	// What survives a crash: the hard state, the snapshot record, the audit
	// store of applied entries, and the Raft log after the snapshot. log holds
	// the whole logical log, indexes 1 on, for the invariant checks: the part
	// from snap.Index on is what the WAL holds, and a restart rebuilds the part
	// before it from the store.
	hs    raft.HardState
	snap  raft.Snapshot
	store []raft.Entry
	log   []raft.Entry

	ckpt       *checkpoint // a snapshot point waiting for the log to move on
	hiApplied  uint64      // the highest applied index this node ever reached
	installing bool        // a snapshot transfer made progress since the last restart

	// Volatile state machine, rebuilt after a crash by re-applying the log.
	applied uint64
	tip     raft.Hash
	has     []bool // has[cmd]: the command was applied here
	// The client-visible state: how many commands were applied and a digest
	// chained over their ids in order (see chainDigest).
	cn int
	cd raft.Hash

	// Client requests this node is working on. They live in memory only, so a
	// crash forgets them and the client's timeout is what ends the wait.
	props []proposal    // appends proposed here, waiting to be applied
	reads []pendingRead // reads waiting for ReadIndex and then for apply

	lastCommit uint64
	isLeader   bool
	leaderTerm uint64 // the term this node last became leader in
	candTerm   uint64 // the last term this node was observed campaigning in
	votedAt    Time   // when this node last granted a vote
}

type cmdState struct{ submitted, acked bool }

type cluster struct {
	cfg   Config
	now   Time
	seq   uint64
	q     eventQueue
	nodes []*simNode
	net   *network
	chk   checker
	tr    *tracer
	stats Stats
	viol  *Violation

	chaosRng  *Rand
	clientRng *Rand
	batchRng  *Rand // decides which proposals wait for company; its own stream so the others are unchanged

	cmds    []cmdState // cmds[id-1]
	clients []client
	reqs    []clientReq // every attempt any client made; an index is its id
	hist    []Op

	healAt   Time
	deadline Time
	healed   bool
	stopAt   Time // clients stop starting new operations at this time

	// Targeted crash points, in permille, set by the chaos process: crash a node
	// moments after it grants a vote, or moments after a leader takes a command.
	crashOnVotePM    int
	crashOnProposePM int
	crashOnChunkPM   int // crash a node moments after it stored a chunk of a snapshot

	events int
}

// Run executes one deterministic simulation and reports the result.
func Run(cfg Config) (res Result) {
	cfg = cfg.withDefaults()
	c := &cluster{
		cfg:       cfg,
		tr:        newTracer(cfg.Trace),
		chaosRng:  Stream(cfg.Seed, "chaos", 0),
		clientRng: Stream(cfg.Seed, "client", 0),
		batchRng:  Stream(cfg.Seed, "batch", 0),
		net:       newNetwork(cfg.Nodes, Stream(cfg.Seed, "net", 0)),
	}
	c.stats.EntriesDelivered = make([]int, cfg.Nodes)
	c.stats.EntriesStored = make([]int, cfg.Nodes)
	defer func() {
		if r := recover(); r != nil {
			c.fail(InvPanic, "%v", r)
		}
		res = c.result()
	}()
	c.boot()
	c.loop()
	if c.viol == nil {
		c.finalChecks()
	}
	return
}

func (c *cluster) result() Result {
	var committed int
	for _, n := range c.nodes {
		if int(n.applied) > committed {
			committed = int(n.applied)
		}
	}
	c.stats.LogLength = committed
	c.closeHistory()
	return Result{
		Seed: c.cfg.Seed, Nodes: c.cfg.Nodes, TraceHash: c.tr.sum(), Stats: c.stats,
		EndTime: c.now, Violation: c.viol, Tail: c.tr.tail(), History: c.hist,
	}
}

func (c *cluster) fail(inv, format string, args ...any) {
	if c.viol != nil {
		return
	}
	c.viol = &Violation{Invariant: inv, At: c.now, Detail: fmt.Sprintf(format, args...)}
	c.tr.printf(c.now, "VIOLATION %s: %s", inv, c.viol.Detail)
}

func (c *cluster) failV(v *Violation) {
	if v != nil && c.viol == nil {
		c.fail(v.Invariant, "%s", v.Detail)
	}
}

func (c *cluster) push(e event) {
	c.seq++
	e.seq = c.seq
	c.q.push(&e)
}

func (c *cluster) boot() {
	ids := make([]raft.ID, c.cfg.Nodes)
	for i := range ids {
		ids[i] = raft.ID(i + 1)
	}
	for i := range ids {
		n := &simNode{
			id:        ids[i],
			rng:       Stream(c.cfg.Seed, "node", i),
			tickEvery: Time(tickMS + Stream(c.cfg.Seed, "clock", i).Range(-1, 1)),
		}
		c.nodes = append(c.nodes, n)
	}
	for i := range c.nodes {
		c.startNode(i)
	}
	c.clients = make([]client, numClients)
	for k := range c.clients {
		c.clients[k] = client{hint: -1, cur: -1}
		c.push(event{at: Time(c.clientRng.Range(50, 200)), kind: evClient, node: k})
	}
	if !c.cfg.Calm {
		c.push(event{at: Time(c.chaosRng.Range(300, 1200)), kind: evChaos})
	}
	if c.cfg.OutageNode > 0 {
		c.push(event{at: c.cfg.OutageFrom, kind: evOutage, node: c.cfg.OutageNode - 1})
	}
	c.healAt = c.cfg.ChaosFor
	c.stopAt = c.healAt + 3_000
	c.deadline = c.healAt + c.cfg.SettleFor
	c.push(event{at: c.healAt, kind: evHeal})
	if c.cfg.TamperAt > 0 {
		c.push(event{at: c.cfg.TamperAt, kind: evTamper, node: c.cfg.TamperNode - 1})
	}
}

// startNode (re)creates the raft node for slot i from its persisted state: the
// snapshot record, the log after it and the audit store. The store is the state
// machine, so the node resumes applied through its end. When the log after the
// snapshot does not reach the store's last entry (a crash during an install
// left the store ahead), the store's end becomes the snapshot.
func (c *cluster) startNode(i int) {
	n := c.nodes[i]
	ids := make([]raft.ID, len(c.nodes))
	for k := range ids {
		ids[k] = raft.ID(k + 1)
	}
	if bad := raft.Verify(n.store); bad != nil {
		c.fail(InvStoreChain, "node %d store: %v", n.id, bad)
		return
	}
	L := uint64(len(n.store))
	var head raft.Hash
	if L > 0 {
		head = n.store[L-1].Hash
	}
	if L < n.snap.Index {
		c.fail(InvHostContract, "node %d store holds %d entries, fewer than its snapshot at %d", n.id, L, n.snap.Index)
		return
	}
	if n.snap.Index > 0 && n.store[n.snap.Index-1].Hash != n.snap.Hash {
		c.fail(InvSnapshotAgrees, "node %d snapshot at %d does not match its store", n.id, n.snap.Index)
		return
	}
	suffix := append([]raft.Entry(nil), n.log[n.snap.Index:]...)
	covered := L == n.snap.Index || (L-n.snap.Index <= uint64(len(suffix)) && suffix[L-n.snap.Index-1].Hash == head)
	// The state machine is the store: rebuild it, checking the snapshot's
	// meta against the state at the snapshot's index on the way.
	n.cn, n.cd, n.has, n.tip = 0, raft.Hash{}, n.has[:0], raft.Hash{}
	for _, e := range n.store {
		c.smReplay(n, e)
		if e.Index == n.snap.Index && n.snap.Index > 0 {
			if cn, cd, ok := parseMeta(n.snap.Meta); !ok || cn != n.cn || cd != n.cd {
				c.fail(InvSnapshotMeta, "node %d snapshot at %d carries a state that differs from replaying its store", n.id, e.Index)
				return
			}
		}
	}
	if !covered {
		c.tr.printf(c.now, "restart n%d: the log does not reach the store (%d), the store becomes the snapshot", n.id, L)
		n.snap = raft.Snapshot{Index: L, Term: n.store[L-1].Term, Hash: head, Meta: metaOf(n.cn, n.cd)}
		suffix = nil
	}
	rn, err := raft.New(raft.Config{
		ID: n.id, Peers: ids, ElectionTick: electionTicks, HeartbeatTick: heartbeatTick, Rand: n.rng,
		PreVote: c.cfg.PreVote, CheckQuorum: c.cfg.CheckQuorum,
	}, raft.Restored{HardState: n.hs, Snapshot: n.snap, Entries: suffix, Applied: L})
	if err != nil {
		c.fail(InvHashChain, "node %d refused to restart on its persisted log: %v", n.id, err)
		return
	}
	// The logical log is the store up to the snapshot and the log after it.
	full := append(append([]raft.Entry(nil), n.store[:n.snap.Index]...), suffix...)
	if covered {
		for k := range full {
			if k >= len(n.log) || n.log[k].Hash != full[k].Hash {
				c.fail(InvSnapshotAgrees, "node %d: the store and the log after the snapshot do not rebuild the log it had (index %d)", n.id, k+1)
				return
			}
		}
	}
	n.log = full
	if n.hiApplied > L {
		c.fail(InvAppliedBackwards, "node %d restarted applied through %d, after reaching %d", n.id, L, n.hiApplied)
		return
	}
	n.node, n.up = rn, true
	n.applied, n.lastCommit, n.isLeader = L, L, false
	n.props, n.reads, n.ckpt, n.installing = nil, nil, nil, false
	n.epoch++
	c.push(event{at: c.now + Time(n.rng.Range(1, int(n.tickEvery))), kind: evTick, node: i, epoch: n.epoch})
}

func (c *cluster) loop() {
	for c.viol == nil && len(c.q) > 0 {
		ev := c.q.pop()
		c.now = ev.at
		c.events++
		c.stats.Events = c.events
		if c.events > maxEvents {
			c.fail(InvLiveness, "run exceeded %d events", maxEvents)
			return
		}
		switch ev.kind {
		case evTick:
			c.onTick(ev)
		case evDeliver:
			c.onDeliver(ev)
		case evClient:
			c.onClient(ev.node)
		case evRequest:
			c.onRequest(ev.req)
		case evReply:
			c.onReply(ev.req, ev.rep)
		case evTimeout:
			c.onTimeout(ev.req)
		case evSettle:
			if n := c.nodes[ev.node]; n.up && n.epoch == ev.epoch {
				c.settle(ev.node)
			}
		case evChaos:
			c.onChaos()
		case evCrash:
			if n := c.nodes[ev.node]; n.up && n.epoch == ev.epoch && !c.healed {
				c.crash(ev.node, ev.arg)
			}
		case evTamper:
			c.tamper(ev.node)
		case evOutage:
			c.outage(ev.node)
		case evRestart:
			if n := c.nodes[ev.node]; !n.up && n.epoch == ev.epoch {
				c.restart(ev.node)
			}
		case evFetch:
			c.onFetch(ev)
		case evChunk:
			c.onChunk(ev)
		case evInstall:
			c.onInstall(ev)
		case evHeal:
			c.onHeal()
		case evCheck:
			if c.onCheck() {
				return
			}
		}
		if c.events%fullCheckEach == 0 {
			c.failV(checkLogsFull(c.diskLogs()))
			c.failV(c.checkStores())
		}
	}
}

func (c *cluster) onTick(ev *event) {
	n := c.nodes[ev.node]
	if !n.up || n.epoch != ev.epoch {
		return
	}
	n.node.Tick()
	c.settle(ev.node)
	c.push(event{at: c.now + n.tickEvery, kind: evTick, node: ev.node, epoch: n.epoch})
}

func (c *cluster) onDeliver(ev *event) {
	n := c.nodes[ev.node]
	if !n.up {
		c.stats.DroppedNodeDown++
		c.tr.printf(c.now, "drop-down %v", ev.msg)
		return
	}
	c.stats.Delivered++
	c.tr.printf(c.now, "deliver %v", ev.msg)
	c.stats.EntriesDelivered[ev.node] += len(ev.msg.Entries)
	if ev.msg.Type == raft.MsgSnap && uint64(len(n.store)) < ev.msg.Snap.Index {
		// The raft node is told about a snapshot only once the store holds its
		// entries; until then the host fetches them from the sender.
		c.requestChunk(ev.node, ev.msg)
		return
	}
	n.node.Step(ev.msg)
	c.settle(ev.node)
}

// route applies the fault model to one transmission from node index from to
// node index to and returns the delay of each copy that will arrive: none when
// it is dropped, two when it is duplicated. what names the transmission in the
// trace.
func (c *cluster) route(from, to int, what string) []Time {
	c.stats.MessagesSent++
	if c.net.blocked[from][to] {
		c.stats.DroppedPartiton++
		c.tr.printf(c.now, "drop-partition %s", what)
		return nil
	}
	if c.net.rng.Chance(c.net.dropPM) {
		c.stats.DroppedRandom++
		c.tr.printf(c.now, "drop-random %s", what)
		return nil
	}
	copies := 1
	if c.net.rng.Chance(c.net.dupPM) {
		copies = 2
		c.stats.Duplicated++
		c.tr.printf(c.now, "duplicate %s", what)
	}
	delays := make([]Time, copies)
	for k := range delays {
		delays[k] = c.net.delay()
	}
	return delays
}

// send puts a message on the simulated network, applying the fault model.
func (c *cluster) send(m raft.Message) {
	for _, d := range c.route(int(m.From)-1, int(m.To)-1, m.String()) {
		c.push(event{at: c.now + d, kind: evDeliver, node: int(m.To) - 1, msg: m})
	}
}

// settle drains the node's Ready under the host contract (persist, then send,
// then apply) and then runs the per-step invariant checks.
func (c *cluster) settle(i int) {
	n := c.nodes[i]
	for n.node.HasReady() && c.viol == nil {
		rd := n.node.Ready()
		var persistFrom uint64
		if rd.Snapshot != nil {
			c.adopt(i, *rd.Snapshot)
			if c.viol != nil {
				return
			}
		}
		if rd.HardState != nil {
			n.hs = *rd.HardState
		}
		if len(rd.Entries) > 0 {
			persistFrom = rd.Entries[0].Index
			if persistFrom < 1 || persistFrom <= n.snap.Index || persistFrom-1 > uint64(len(n.log)) {
				c.fail(InvHostContract, "node %d asked to persist from index %d with %d stored", n.id, persistFrom, len(n.log))
				return
			}
			n.log = append(n.log[:persistFrom-1], rd.Entries...)
			if n.node.Status().State != raft.Leader {
				c.stats.EntriesStored[i] += len(rd.Entries)
			}
			if len(rd.Entries) > 1 && n.node.Status().State == raft.Leader {
				c.stats.BatchedReadies++
			}
			c.failV(c.chk.observeAppend(i, c.diskLogs(), persistFrom))
		}
		c.tr.printf(c.now, "ready n%d term=%d vote=%d persist-from=%d out=%d apply=%d",
			n.id, n.hs.Term, n.hs.VotedFor, persistFrom, len(rd.Messages), len(rd.CommittedEntries))
		for _, rs := range rd.ReadStates {
			c.readConfirmed(i, rs)
		}
		for _, m := range rd.Messages {
			c.send(m)
			if m.Type == raft.MsgVoteResp && m.Granted {
				// Aim a crash at the instant the vote was given: the window in
				// which a vote that was not made durable would be forgotten.
				n.votedAt = c.now
				c.maybeCrashSoon(i, c.crashOnVotePM, 2, 10)
			}
		}
		for _, e := range rd.CommittedEntries {
			c.apply(i, e)
		}
		c.serveReads(i)
		c.checkpoint(i)
	}
	if c.viol == nil {
		c.observe(i)
	}
}

// observe runs the invariant checks that look at node i after a step.
func (c *cluster) observe(i int) {
	n := c.nodes[i]
	st := n.node.Status()
	if st.Term > c.stats.MaxTerm {
		c.stats.MaxTerm = st.Term
	}
	if st.ChainRejects > 0 {
		c.fail(InvChainRejectNoOp, "node %d refused an honest leader's entries on hash-chain grounds", n.id)
		return
	}
	if st.LastIndex != uint64(len(n.log)) {
		c.fail(InvHostContract, "node %d holds %d entries in memory but %d on disk", n.id, st.LastIndex, len(n.log))
		return
	}
	if st.State == raft.Leader && !n.isLeader {
		n.isLeader, n.leaderTerm = true, st.Term
		c.stats.LeaderElections++
		c.tr.printf(c.now, "leader n%d term=%d", n.id, st.Term)
		c.failV(c.chk.observeLeader(n.id, st.Term, n.log))
	} else if st.State != raft.Leader {
		if n.isLeader {
			c.leaderLost(i)
		}
		n.isLeader = false
		c.failUnconfirmedReads(i)
	}
	if st.State == raft.Candidate && st.Term != n.candTerm {
		n.candTerm = st.Term
		c.stats.Campaigns++
	}
	if st.Commit > n.lastCommit {
		c.failV(c.chk.observeCommit(n.id, st.Term, n.lastCommit+1, st.Commit, n.log, c.leaders()))
		n.lastCommit = st.Commit
	}
}

// leaderLost counts a leader that stopped leading although it could still reach
// a majority of the cluster and no node led in a newer term: a healthy leader
// pushed out, which is what a rejoining node with an inflated term does. "Could
// reach" means the links in both directions are open to enough live nodes; it
// does not look at message drops or delays.
func (c *cluster) leaderLost(i int) {
	n := c.nodes[i]
	reach := 1
	for j, p := range c.nodes {
		if j != i && p.up && !c.net.blocked[i][j] && !c.net.blocked[j][i] {
			reach++
		}
		if j != i && p.up && p.isLeader && p.node.Status().Term > n.leaderTerm {
			return
		}
	}
	if reach >= len(c.nodes)/2+1 {
		c.stats.NeedlessDeposed++
	}
}

func (c *cluster) leaders() []leaderView {
	var out []leaderView
	for _, n := range c.nodes {
		if n.up && n.isLeader {
			out = append(out, leaderView{id: n.id, term: n.node.Status().Term, log: n.log})
		}
	}
	return out
}

func (c *cluster) diskLogs() [][]raft.Entry {
	out := make([][]raft.Entry, len(c.nodes))
	for i, n := range c.nodes {
		out[i] = n.log
	}
	return out
}

// apply takes the next committed entry from raft into the state machine, which
// is the store. An entry the store already holds, because a snapshot transfer
// brought it ahead of raft, is checked against the store and not applied twice.
func (c *cluster) apply(i int, e raft.Entry) {
	n := c.nodes[i]
	if e.Index <= uint64(len(n.store)) {
		if n.store[e.Index-1].Hash != e.Hash {
			c.fail(InvSnapshotAgrees, "node %d was handed index %d, which its store holds as a different entry", n.id, e.Index)
			return
		}
		c.answerProposal(i, e)
		return
	}
	if e.Index != uint64(len(n.store))+1 {
		c.fail(InvHostContract, "node %d applied index %d after %d", n.id, e.Index, len(n.store))
		return
	}
	c.smAppend(i, e, true)
}

// smAppend appends e to the store and updates the state machine. live is true
// for an entry raft delivered, whose client may be waiting for it.
func (c *cluster) smAppend(i int, e raft.Entry, live bool) {
	n := c.nodes[i]
	n.store = append(n.store, e)
	n.applied, n.tip = e.Index, e.Hash
	if n.applied > n.hiApplied {
		n.hiApplied = n.applied
	}
	c.failV(c.chk.observeApply(n.id, e))
	if live {
		c.answerProposal(i, e)
	}
	if e.IsNoop() {
		return
	}
	id := cmdID(e.Data)
	c.smApply(n, id)
	if id >= 1 && id <= uint64(len(c.cmds)) && !c.cmds[id-1].acked {
		c.cmds[id-1].acked = true
		c.stats.CommandsAcked++
		c.tr.printf(c.now, "ack cmd=%d index=%d", id, e.Index)
	}
}

// smApply records command id in the node's client-visible state.
func (c *cluster) smApply(n *simNode, id uint64) {
	n.cn, n.cd = n.cn+1, chainDigest(n.cd, id)
	for uint64(len(n.has)) <= id {
		n.has = append(n.has, false)
	}
	n.has[id] = true
}

// smReplay applies an entry already in the store to a state machine being
// rebuilt after a restart: nothing is observed or acknowledged again.
func (c *cluster) smReplay(n *simNode, e raft.Entry) {
	n.applied, n.tip = e.Index, e.Hash
	if !e.IsNoop() {
		c.smApply(n, cmdID(e.Data))
	}
}

// Commands are an 8-byte id plus a little filler, so they differ in size.
func makeCmd(id uint64, filler int) []byte {
	b := make([]byte, 8+filler)
	binary.BigEndian.PutUint64(b, id)
	for i := 8; i < len(b); i++ {
		b[i] = byte(id) + byte(i)
	}
	return b
}

func cmdID(data []byte) uint64 {
	if len(data) < 8 {
		return 0
	}
	return binary.BigEndian.Uint64(data)
}
