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

	// What survives a crash.
	hs  raft.HardState
	log []raft.Entry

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
	c.push(event{at: Time(c.chaosRng.Range(300, 1200)), kind: evChaos})
	c.healAt = c.cfg.ChaosFor
	c.stopAt = c.healAt + 3_000
	c.deadline = c.healAt + c.cfg.SettleFor
	c.push(event{at: c.healAt, kind: evHeal})
	if c.cfg.TamperAt > 0 {
		c.push(event{at: c.cfg.TamperAt, kind: evTamper, node: c.cfg.TamperNode - 1})
	}
}

// startNode (re)creates the raft node for slot i from its persisted state.
func (c *cluster) startNode(i int) {
	n := c.nodes[i]
	ids := make([]raft.ID, len(c.nodes))
	for k := range ids {
		ids[k] = raft.ID(k + 1)
	}
	rn, err := raft.New(raft.Config{
		ID: n.id, Peers: ids, ElectionTick: electionTicks, HeartbeatTick: heartbeatTick, Rand: n.rng,
		PreVote: c.cfg.PreVote, CheckQuorum: c.cfg.CheckQuorum,
	}, raft.Restored{HardState: n.hs, Entries: append([]raft.Entry(nil), n.log...)})
	if err != nil {
		c.fail(InvHashChain, "node %d refused to restart on its persisted log: %v", n.id, err)
		return
	}
	n.node, n.up = rn, true
	n.applied, n.tip, n.lastCommit, n.isLeader = 0, raft.Hash{}, 0, false
	n.cn, n.cd, n.props, n.reads = 0, raft.Hash{}, nil, nil
	n.has = n.has[:0]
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
		case evRestart:
			if n := c.nodes[ev.node]; !n.up && n.epoch == ev.epoch {
				c.restart(ev.node)
			}
		case evHeal:
			c.onHeal()
		case evCheck:
			if c.onCheck() {
				return
			}
		}
		if c.events%fullCheckEach == 0 {
			c.failV(checkLogsFull(c.diskLogs()))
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
	n.node.Step(ev.msg)
	c.settle(ev.node)
}

// send puts a message on the simulated network, applying the fault model.
func (c *cluster) send(m raft.Message) {
	c.stats.MessagesSent++
	from, to := int(m.From)-1, int(m.To)-1
	if c.net.blocked[from][to] {
		c.stats.DroppedPartiton++
		c.tr.printf(c.now, "drop-partition %v", m)
		return
	}
	if c.net.rng.Chance(c.net.dropPM) {
		c.stats.DroppedRandom++
		c.tr.printf(c.now, "drop-random %v", m)
		return
	}
	copies := 1
	if c.net.rng.Chance(c.net.dupPM) {
		copies = 2
		c.stats.Duplicated++
		c.tr.printf(c.now, "duplicate %v", m)
	}
	for k := 0; k < copies; k++ {
		c.push(event{at: c.now + c.net.delay(), kind: evDeliver, node: to, msg: m})
	}
}

// settle drains the node's Ready under the host contract (persist, then send,
// then apply) and then runs the per-step invariant checks.
func (c *cluster) settle(i int) {
	n := c.nodes[i]
	for n.node.HasReady() && c.viol == nil {
		rd := n.node.Ready()
		var persistFrom uint64
		if rd.HardState != nil {
			n.hs = *rd.HardState
		}
		if len(rd.Entries) > 0 {
			persistFrom = rd.Entries[0].Index
			if persistFrom < 1 || persistFrom-1 > uint64(len(n.log)) {
				c.fail(InvHostContract, "node %d asked to persist from index %d with %d stored", n.id, persistFrom, len(n.log))
				return
			}
			n.log = append(n.log[:persistFrom-1], rd.Entries...)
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

func (c *cluster) apply(i int, e raft.Entry) {
	n := c.nodes[i]
	if e.Index != n.applied+1 {
		c.fail(InvHostContract, "node %d applied index %d after %d", n.id, e.Index, n.applied)
		return
	}
	n.applied, n.tip = e.Index, e.Hash
	c.failV(c.chk.observeApply(n.id, e))
	c.answerProposal(i, e)
	if e.IsNoop() {
		return
	}
	id := cmdID(e.Data)
	n.cn, n.cd = n.cn+1, chainDigest(n.cd, id)
	for uint64(len(n.has)) <= id {
		n.has = append(n.has, false)
	}
	n.has[id] = true
	if id >= 1 && id <= uint64(len(c.cmds)) && !c.cmds[id-1].acked {
		c.cmds[id-1].acked = true
		c.stats.CommandsAcked++
		c.tr.printf(c.now, "ack cmd=%d index=%d", id, e.Index)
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
