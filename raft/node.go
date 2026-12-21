package raft

import (
	"errors"
	"fmt"
	"sort"
)

// Errors returned by Propose and New.
var (
	ErrNotLeader    = errors.New("raft: not the leader")
	ErrEmptyCommand = errors.New("raft: empty command")
	// ErrCompacted is returned by Compact when the log is already compacted to
	// or past the requested index.
	ErrCompacted = errors.New("raft: log is already compacted past that index")
)

// State is a node's role.
type State uint8

// Roles from Figure 2, plus the pre-candidate a node is while it asks whether an
// election could succeed (see Config.PreVote). A pre-candidate has not changed
// its term or its vote.
const (
	Follower State = iota
	Candidate
	Leader
	PreCandidate
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	case PreCandidate:
		return "pre-candidate"
	}
	return "?"
}

// Rand is the only source of randomness the node may use, injected so the host
// controls (and can seed) it. Intn returns a value in [0, n).
type Rand interface {
	Intn(n int) int
}

// Config configures a node. Times are in ticks; the host decides what a tick
// means in wall-clock terms.
type Config struct {
	ID    ID
	Peers []ID // every member of the cluster, including ID

	// A follower starts an election after a randomized timeout in
	// [ElectionTick, 2*ElectionTick) ticks without hearing from a leader.
	ElectionTick int
	// A leader sends AppendEntries at least every HeartbeatTick ticks.
	HeartbeatTick int
	// MaxEntriesPerMsg bounds the entries in one AppendEntries (default 64).
	MaxEntriesPerMsg int
	// Rand randomizes election timeouts.
	Rand Rand

	// PreVote makes a node whose election timer fires ask the others, at
	// term+1, whether they would vote for it, and campaign only if a majority
	// say yes. It changes neither its term nor its vote until they do, and the
	// asked nodes change nothing either. A node that was cut off from the
	// cluster therefore comes back with the term it left with. A node says yes
	// only if the asker's log is at least as up to date as its own and it has
	// not heard from a leader for ElectionTick ticks.
	PreVote bool
	// CheckQuorum makes a leader step down when fewer than a majority of the
	// cluster (itself included) have answered it within ElectionTick ticks, and
	// makes a node that heard from a leader within ElectionTick ticks ignore
	// vote requests for a higher term instead of adopting that term.
	CheckQuorum bool
}

// Restored is the persisted state a node boots from. The zero value is a fresh
// node.
//
// Snapshot says which entries the host no longer hands back: the log in Entries
// starts at Snapshot.Index+1 and chains from Snapshot.Hash. The zero Snapshot
// means the log starts at index 1. Applied is how far the host's store already
// holds the committed log: the node starts with that index committed and
// applied, and delivers only the entries after it. It cannot be lower than
// Snapshot.Index and cannot pass the last entry. Zero means Snapshot.Index.
type Restored struct {
	HardState HardState
	Snapshot  Snapshot
	Entries   []Entry
	Applied   uint64
}

// Status is a read-only snapshot for the host and the invariant checkers.
type Status struct {
	ID        ID
	Term      uint64
	State     State
	Leader    ID // best-known leader, 0 if unknown
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	// FirstIndex is the lowest index still in the log. Everything below it was
	// compacted; SnapshotIndex is FirstIndex-1.
	FirstIndex    uint64
	SnapshotIndex uint64
	// ChainRejects counts AppendEntries this node refused because the hash
	// chain did not verify. It stays zero unless something is tampered with.
	ChainRejects int
}

// resendHeartbeats is how many heartbeat intervals a batch of entries may go
// unanswered before the leader takes it for lost and sends it again.
const resendHeartbeats = 2

// Node is one Raft participant. It is not safe for concurrent use; the host
// serialises all calls.
type Node struct {
	cfg   Config
	id    ID
	peers []ID // sorted ascending; same order on every node
	self  int  // index of id in peers

	term     uint64
	votedFor ID
	state    State
	leader   ID
	log      *raftLog
	commit   uint64
	applied  uint64

	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int

	now       uint64   // ticks since the node was created
	lastHeard []uint64 // leader: the value of now when peers[i] last answered

	votes []bool   // candidate or pre-candidate: votes[i] is peers[i]'s grant
	next  []uint64 // leader: next index to send to peers[i]
	match []uint64 // leader: highest index known replicated on peers[i]

	// Flow control, leader only: at most one batch of entries is outstanding to
	// a peer. inflight[i] is the last index of the batch sent to peers[i] and
	// not yet answered, or 0 when there is none; sentAt[i] is the value of now
	// when it was sent.
	inflight []uint64
	sentAt   []uint64

	// ReadIndex state, leader only (see ReadIndex).
	readSeq    uint64     // number of the last read round started this term
	readQueue  []readReq  // reads waiting for a round to start
	round      *readRound // the round in flight, or nil
	readStates []ReadState

	// appendDue is set by Propose: the leader owes its followers an
	// AppendEntries, and Ready sends one per peer for however many entries
	// were proposed since the last Ready. See Propose.
	appendDue bool

	// snap describes the log below firstIndex. Its Index is the log's offset.
	snap Snapshot
	// adopted is the snapshot installed from a leader since the last Ready.
	adopted *Snapshot

	msgs         []Message
	persisted    HardState
	chainRejects int
}

// New creates a node from persisted state. It refuses a log whose hash chain
// does not verify: a node must not come back up on a tampered log.
func New(cfg Config, r Restored) (*Node, error) {
	if cfg.ElectionTick <= cfg.HeartbeatTick || cfg.HeartbeatTick <= 0 {
		return nil, fmt.Errorf("raft: need 0 < HeartbeatTick < ElectionTick, got %d and %d", cfg.HeartbeatTick, cfg.ElectionTick)
	}
	if cfg.Rand == nil {
		return nil, errors.New("raft: Config.Rand is required")
	}
	if cfg.MaxEntriesPerMsg <= 0 {
		cfg.MaxEntriesPerMsg = 64
	}
	peers := append([]ID(nil), cfg.Peers...)
	sort.Slice(peers, func(i, j int) bool { return peers[i] < peers[j] })
	self := -1
	for i, p := range peers {
		if p == 0 || (i > 0 && peers[i-1] == p) {
			return nil, fmt.Errorf("raft: invalid or duplicate peer id %d", p)
		}
		if p == cfg.ID {
			self = i
		}
	}
	if self < 0 {
		return nil, fmt.Errorf("raft: peers %v do not include own id %d", peers, cfg.ID)
	}
	snap := r.Snapshot
	if tamper := VerifyFrom(snap.Hash, snap.Index+1, r.Entries); tamper != nil {
		return nil, tamper
	}
	last := snap.Index + uint64(len(r.Entries))
	if r.Applied != 0 && (r.Applied < snap.Index || r.Applied > last) {
		return nil, fmt.Errorf("raft: applied index %d is outside the log %d..%d", r.Applied, snap.Index, last)
	}
	n := &Node{
		cfg:       cfg,
		id:        cfg.ID,
		peers:     peers,
		self:      self,
		term:      r.HardState.Term,
		votedFor:  r.HardState.VotedFor,
		log:       newLog(snap, r.Entries),
		snap:      snap,
		persisted: r.HardState,
	}
	n.commit, n.applied = snap.Index, snap.Index
	if r.Applied != 0 {
		n.commit, n.applied = r.Applied, r.Applied
	}
	n.becomeFollower(n.term, 0)
	return n, nil
}

// Status returns a snapshot of the node.
func (n *Node) Status() Status {
	return Status{
		ID: n.id, Term: n.term, State: n.state, Leader: n.leader,
		Commit: n.commit, Applied: n.applied, LastIndex: n.log.lastIndex(),
		FirstIndex: n.log.firstIndex(), SnapshotIndex: n.log.offset,
		ChainRejects: n.chainRejects,
	}
}

func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

func (n *Node) peerIndex(id ID) int {
	i := sort.Search(len(n.peers), func(i int) bool { return n.peers[i] >= id })
	if i < len(n.peers) && n.peers[i] == id {
		return i
	}
	return -1
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	n.now++
	if n.state == Leader {
		if n.cfg.CheckQuorum && !n.heardFromQuorum() {
			n.becomeFollower(n.term, 0)
			return
		}
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatTick {
			n.heartbeatElapsed = 0
			n.broadcastHeartbeat()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.campaign()
	}
}

// Propose appends a client command to the log if this node is the leader and
// returns the position it was given. The command is not committed yet: that is
// known only when it later appears in Ready.CommittedEntries.
//
// Propose does not send anything. It records that followers are owed entries,
// and the next Ready carries one AppendEntries for everything proposed since
// the last one to each peer with no batch outstanding; a peer with one gets
// them when it answers. A host that calls Propose for each of many queued
// client requests before taking a Ready therefore replicates them all in one
// message per peer (up to MaxEntriesPerMsg) and one disk write, instead of one
// of each per request.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	if len(data) == 0 {
		return 0, 0, ErrEmptyCommand
	}
	if n.state != Leader {
		return 0, 0, ErrNotLeader
	}
	e := n.log.appendNew(n.term, append([]byte(nil), data...))
	n.match[n.self] = e.Index
	n.next[n.self] = e.Index + 1
	n.maybeCommit()
	n.appendDue = true
	return e.Index, e.Term, nil
}

// Compact drops the log up to and including index, which the host must already
// hold durably in its store: the node will never hand those entries out again,
// and a follower that needs them is sent the snapshot instead. meta is what the
// host's state machine needs to continue from index, and travels with the
// snapshot. index cannot pass the applied index, because only entries the host
// has applied are in its store. It returns ErrCompacted when the log already
// starts past index.
func (n *Node) Compact(index uint64, meta []byte) error {
	if index <= n.log.offset {
		return ErrCompacted
	}
	if index > n.applied {
		return fmt.Errorf("raft: cannot compact to %d, only %d is applied", index, n.applied)
	}
	n.log.compact(index)
	n.snap = Snapshot{Index: index, Term: n.log.ents[0].Term, Hash: n.log.ents[0].Hash, Meta: append([]byte(nil), meta...)}
	return nil
}

// readReq is a read waiting for its leadership check. index is the commit index
// the host must apply through before serving it.
type readReq struct {
	ctx   []byte
	index uint64
}

// readRound is one heartbeat round confirming leadership for a batch of reads.
type readRound struct {
	seq   uint64
	acks  []bool // acks[i]: peers[i] answered a message sent after the round began
	reads []readReq
}

// ReadIndex asks the leader to confirm that a linearizable read may be served
// (Raft dissertation, section 6.4). The answer arrives later as a ReadState in
// Ready.ReadStates carrying the same ctx. A follower returns ErrNotLeader; this
// core does not forward reads.
//
// Three things must hold before the host may read its state machine, and each
// guards against a distinct wrong answer.
//
//  1. The read index is the leader's commit index, and the leader must have
//     committed an entry from its own term first. A fresh leader's commit index
//     can lag behind entries the previous leader already committed and
//     acknowledged, because it learns of them only when an entry of its own term
//     commits (section 5.4.2). Serving at that stale index would miss
//     acknowledged writes. The no-op every new leader appends is that entry; a
//     read made before it commits waits for it and takes the commit index at
//     that moment.
//
//  2. The leader must still be leader. A leader cut off from the rest of the
//     cluster does not know it was replaced: nobody tells it, and a successor
//     may already have committed newer writes. Answering from its own state
//     would return old data after those writes were acknowledged, which breaks
//     linearizability. So the leader runs a heartbeat round and waits for a
//     quorum to answer. A quorum answering in this term means no other leader
//     can have been elected since the round began, because it would need a
//     vote from one of those nodes.
//
//  3. The heartbeats must have been sent after the read was requested. An
//     answer to an older heartbeat proves leadership only as of then. Each round
//     has a number carried in MsgApp.ReadRound and echoed back; only echoes of
//     the round in flight count.
//
// Reads that arrive while a round is in flight wait and share the next one, so
// a burst of reads costs two heartbeat rounds, not one per read. Only after the
// round completes does the read index get served: the host applies through
// ReadState.Index and then reads.
//
// ctx is returned unchanged in ReadState.Ctx. It identifies the read to the
// host and need not be unique to the node.
func (n *Node) ReadIndex(ctx []byte) error {
	if n.state != Leader {
		return ErrNotLeader
	}
	req := readReq{ctx: append([]byte(nil), ctx...)}
	if n.committedInTerm() {
		req.index = n.commit
	}
	n.readQueue = append(n.readQueue, req)
	if n.startRound() {
		n.broadcastHeartbeat()
	}
	return nil
}

// committedInTerm reports whether the leader's commit index covers an entry of
// the current term, which is what makes it at least as high as every index any
// earlier leader committed.
func (n *Node) committedInTerm() bool {
	t, _ := n.log.term(n.commit)
	return t == n.term
}

// startRound begins a leadership round for the queued reads, if none is in
// flight and the leader has committed in its term. The caller broadcasts when
// it returns true.
func (n *Node) startRound() bool {
	if n.round != nil || len(n.readQueue) == 0 || !n.committedInTerm() {
		return false
	}
	for i := range n.readQueue {
		if n.readQueue[i].index == 0 { // asked before the no-op committed
			n.readQueue[i].index = n.commit
		}
	}
	n.readSeq++
	n.round = &readRound{seq: n.readSeq, acks: make([]bool, len(n.peers)), reads: n.readQueue}
	n.readQueue = nil
	n.round.acks[n.self] = true
	if n.quorum() == 1 {
		n.finishRound()
		return false
	}
	return true
}

// ackRound records that peers[p] answered a message of round seq.
func (n *Node) ackRound(p int, seq uint64) {
	r := n.round
	if r == nil || r.seq != seq {
		return // an answer to an older round proves nothing about now
	}
	r.acks[p] = true
	acks := 0
	for _, a := range r.acks {
		if a {
			acks++
		}
	}
	if acks >= n.quorum() {
		n.finishRound()
		if n.startRound() {
			n.broadcastHeartbeat()
		}
	}
}

// finishRound releases the reads of the round in flight.
func (n *Node) finishRound() {
	for _, r := range n.round.reads {
		n.readStates = append(n.readStates, ReadState{Index: r.index, Ctx: r.ctx})
	}
	n.round = nil
}

// Step feeds one received message to the node.
func (n *Node) Step(m Message) {
	if m.To != n.id || m.From == n.id || n.peerIndex(m.From) < 0 {
		return
	}
	// Pre-votes are about a term the sender has not entered, so they are
	// handled before the term comparison below and never move this node's term.
	switch m.Type {
	case MsgPreVote:
		n.handlePreVote(m)
		return
	case MsgPreVoteResp:
		n.handlePreVoteResp(m)
		return
	}
	switch {
	case m.Term > n.term:
		if m.Type == MsgVote && n.cfg.CheckQuorum && n.heardFromLeader() {
			// A leader is alive as far as this node can tell, so a candidate
			// for a higher term is a node that missed it. Adopting its term
			// would end the leader's term.
			return
		}
		// A newer term always wins: adopt it and fall back to follower.
		lead := ID(0)
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
	case m.Term < n.term:
		// Stale sender. Requests get a reply carrying our term so the sender
		// steps down; stale responses are dropped.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Term: n.term})
		case MsgApp, MsgSnap:
			n.send(Message{Type: MsgAppResp, To: m.From, Term: n.term})
		}
		return
	}
	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgApp:
		n.handleApp(m)
	case MsgSnap:
		n.handleSnap(m)
	case MsgAppResp:
		n.handleAppResp(m)
	}
}

// HasReady reports whether Ready would return anything.
func (n *Node) HasReady() bool {
	return len(n.msgs) > 0 || n.appendDue || len(n.readStates) > 0 || n.log.unstable != 0 || n.adopted != nil || n.commit > n.applied || n.hardState() != n.persisted
}

// Ready drains the node's pending output. See the Ready type for the contract.
func (n *Node) Ready() Ready {
	var rd Ready
	if n.appendDue {
		n.broadcastAppend() // clears appendDue
	}
	if hs := n.hardState(); hs != n.persisted {
		rd.HardState = &hs
		n.persisted = hs
	}
	rd.Snapshot, n.adopted = n.adopted, nil
	rd.Entries = n.log.takeUnstable()
	rd.Messages, n.msgs = n.msgs, nil
	rd.ReadStates, n.readStates = n.readStates, nil
	if n.commit > n.applied {
		rd.CommittedEntries = n.log.slice(n.applied+1, n.commit+1)
		n.applied = n.commit
	}
	return rd
}

func (n *Node) hardState() HardState { return HardState{Term: n.term, VotedFor: n.votedFor} }

func (n *Node) send(m Message) {
	m.From = n.id
	n.msgs = append(n.msgs, m)
}

// resetElectionTimer picks a fresh randomized timeout in [E, 2E).
func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.cfg.ElectionTick + n.cfg.Rand.Intn(n.cfg.ElectionTick)
}

func (n *Node) becomeFollower(term uint64, lead ID) {
	if term > n.term {
		n.term = term
		n.votedFor = 0
	}
	n.state = Follower
	n.leader = lead
	n.votes, n.next, n.match, n.lastHeard = nil, nil, nil, nil
	n.inflight, n.sentAt = nil, nil
	// Reads that were waiting on this leader are abandoned: it no longer knows
	// it can answer them. The host fails them.
	n.readQueue, n.round = nil, nil
	n.appendDue = false
	n.resetElectionTimer()
}

// campaign is what an expired election timer does: ask for pre-votes if they
// are on and there is anyone to ask, otherwise start the election itself.
func (n *Node) campaign() {
	if n.cfg.PreVote && n.quorum() > 1 {
		n.preCampaign()
		return
	}
	n.startElection()
}

// preCampaign asks every peer whether it would vote for this node at term+1.
// It changes neither the term nor the vote.
func (n *Node) preCampaign() {
	n.state = PreCandidate
	n.leader = 0
	n.votes = make([]bool, len(n.peers))
	n.votes[n.self] = true
	n.resetElectionTimer()
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		n.send(Message{
			Type: MsgPreVote, To: p, Term: n.term + 1,
			LastLogIndex: n.log.lastIndex(), LastLogTerm: n.log.lastTerm(),
		})
	}
}

// startElection bumps the term, votes for self and asks everyone else.
func (n *Node) startElection() {
	n.term++
	n.votedFor = n.id
	n.state = Candidate
	n.leader = 0
	n.votes = make([]bool, len(n.peers))
	n.votes[n.self] = true
	n.resetElectionTimer()
	if n.quorum() == 1 {
		n.becomeLeader()
		return
	}
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		n.send(Message{
			Type: MsgVote, To: p, Term: n.term,
			LastLogIndex: n.log.lastIndex(), LastLogTerm: n.log.lastTerm(),
		})
	}
}

func (n *Node) becomeLeader() {
	n.state = Leader
	n.leader = n.id
	n.heartbeatElapsed = 0
	n.votes = nil
	n.readSeq = 0
	n.lastHeard = make([]uint64, len(n.peers))
	for i := range n.lastHeard {
		n.lastHeard[i] = n.now // winning counts as hearing from the voters
	}
	n.next = make([]uint64, len(n.peers))
	n.match = make([]uint64, len(n.peers))
	n.inflight = make([]uint64, len(n.peers))
	n.sentAt = make([]uint64, len(n.peers))
	for i := range n.peers {
		n.next[i] = n.log.lastIndex() + 1
	}
	// The no-op lets this leader commit everything from earlier terms: the
	// commit rule only counts entries from the current term.
	e := n.log.appendNew(n.term, nil)
	n.match[n.self] = e.Index
	n.next[n.self] = e.Index + 1
	n.maybeCommit()
	n.broadcastAppend()
}

// handleVote implements RequestVote's receiver rules (Figure 2).
func (n *Node) handleVote(m Message) {
	canVote := n.votedFor == 0 || n.votedFor == m.From
	grant := canVote && n.logUpToDate(m)
	if grant {
		n.votedFor = m.From
		n.electionElapsed = 0
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Term: n.term, Granted: grant})
}

// logUpToDate reports whether the log described by a vote or pre-vote request is
// at least as up to date as ours: higher last term wins, and on equal terms the
// longer log wins (section 5.4.1).
func (n *Node) logUpToDate(m Message) bool {
	return m.LastLogTerm > n.log.lastTerm() ||
		(m.LastLogTerm == n.log.lastTerm() && m.LastLogIndex >= n.log.lastIndex())
}

// heardFromLeader reports whether this node has a leader it has heard from
// within the minimum election timeout. A leader counts as having heard from
// itself.
func (n *Node) heardFromLeader() bool {
	if n.state == Leader {
		return true
	}
	return n.leader != 0 && n.electionElapsed < n.cfg.ElectionTick
}

// heardFromQuorum reports whether, counting itself, a majority of the cluster
// has answered this leader within the last ElectionTick ticks.
func (n *Node) heardFromQuorum() bool {
	heard := 1
	for i, at := range n.lastHeard {
		if i != n.self && n.now-at < uint64(n.cfg.ElectionTick) {
			heard++
		}
	}
	return heard >= n.quorum()
}

// handlePreVote answers a request to vote at term m.Term, which is the sender's
// term plus one. It grants only if that term is newer than ours, the sender's
// log is up to date and no leader has been heard from lately. Nothing about
// this node changes: not its term, not its vote, not its election timer. A
// refusal carries our own term, so a sender that is behind learns of it.
func (n *Node) handlePreVote(m Message) {
	resp := Message{Type: MsgPreVoteResp, To: m.From, Term: n.term}
	if m.Term > n.term && n.logUpToDate(m) && !n.heardFromLeader() {
		resp.Term, resp.Granted = m.Term, true
	}
	n.send(resp)
}

// handlePreVoteResp counts a pre-vote for this pre-candidate and starts the
// election once a majority have granted. A grant carries the term asked about,
// which is not a term anyone has entered, so it is never adopted. A refusal
// carries the refuser's own term, which is adopted if it is newer.
func (n *Node) handlePreVoteResp(m Message) {
	if !m.Granted {
		if m.Term > n.term {
			n.becomeFollower(m.Term, 0)
		}
		return
	}
	if n.state != PreCandidate || m.Term != n.term+1 {
		return // an answer to an older round
	}
	n.votes[n.peerIndex(m.From)] = true
	granted := 0
	for _, v := range n.votes {
		if v {
			granted++
		}
	}
	if granted >= n.quorum() {
		n.startElection()
	}
}

func (n *Node) handleVoteResp(m Message) {
	if n.state != Candidate {
		return
	}
	n.votes[n.peerIndex(m.From)] = m.Granted || n.votes[n.peerIndex(m.From)]
	granted := 0
	for _, v := range n.votes {
		if v {
			granted++
		}
	}
	if granted >= n.quorum() {
		n.becomeLeader()
	}
}

// handleApp implements AppendEntries' receiver rules (Figure 2), plus the hash
// chain checks. Everything is verified before the log is touched, so a refused
// batch leaves no trace.
func (n *Node) handleApp(m Message) {
	switch n.state {
	case Candidate, PreCandidate:
		n.becomeFollower(m.Term, m.From) // a leader exists for our term
	case Leader:
		return // two leaders in one term cannot happen
	}
	n.leader = m.From
	n.electionElapsed = 0

	resp := Message{Type: MsgAppResp, To: m.From, Term: n.term, ReadRound: m.ReadRound}
	last := n.log.lastIndex()

	if m.PrevLogIndex < n.log.offset {
		// The leader is behind on how far this node has compacted. The entries
		// up to offset are committed here, so they are the leader's too; skip
		// them and match from the sentinel.
		skip := n.log.offset - m.PrevLogIndex
		if uint64(len(m.Entries)) < skip {
			resp.Success, resp.MatchIndex = true, m.PrevLogIndex+uint64(len(m.Entries))
			n.send(resp)
			return
		}
		at := m.Entries[skip-1]
		if at.Index != n.log.offset || at.Term != n.log.ents[0].Term || at.Hash != n.log.ents[0].Hash {
			n.chainRejects++
			resp.ChainFault = true
			n.send(resp)
			return
		}
		m.PrevLogIndex, m.PrevLogTerm, m.PrevHash = n.log.offset, at.Term, at.Hash
		m.Entries = m.Entries[skip:]
	}
	if m.PrevLogIndex > last {
		resp.ConflictIndex = last + 1
		n.send(resp)
		return
	}
	if t, _ := n.log.term(m.PrevLogIndex); t != m.PrevLogTerm {
		resp.ConflictTerm = t
		resp.ConflictIndex = n.log.firstIndexOfTerm(m.PrevLogIndex)
		n.send(resp)
		return
	}
	if n.log.hash(m.PrevLogIndex) != m.PrevHash ||
		VerifyFrom(m.PrevHash, m.PrevLogIndex+1, m.Entries) != nil {
		n.chainRejects++
		resp.ChainFault = true
		n.send(resp)
		return
	}
	off, fault := n.log.findConflict(m.Entries)
	if fault {
		n.chainRejects++
		resp.ChainFault = true
		n.send(resp)
		return
	}
	if off >= 0 {
		first := m.Entries[off].Index
		if first <= n.commit {
			panic(fmt.Sprintf("raft: node %d asked to overwrite committed index %d (commit %d)", n.id, first, n.commit))
		}
		n.log.truncateAfter(first - 1)
		n.log.appendEntries(m.Entries[off:])
	}
	lastNew := m.PrevLogIndex + uint64(len(m.Entries))
	// Commit only up to the last entry this message proved matches the leader;
	// our log may hold a longer, unverified tail.
	if c := minU64(m.LeaderCommit, lastNew); c > n.commit {
		n.commit = c
	}
	resp.Success = true
	resp.MatchIndex = lastNew
	n.send(resp)
}

// handleSnap answers a leader that could not send entries because it compacted
// them. The host stepped it in only after its store holds the entries up to
// m.Snap.Index with the chain verified (see Message.Snap), so every case here is
// about the log:
//
//   - the snapshot is not ahead of what is committed here: nothing to install,
//     and the answer says how far this node is, so the leader resumes after it;
//   - the log already holds the snapshot's last entry: it is committed on the
//     leader, so the commit index moves there and the log is kept (section 7);
//   - otherwise the log is thrown away and starts after the snapshot, and the
//     snapshot goes out in Ready for the host to persist.
//
// An entry that has the snapshot's index and term but another hash is refused
// like any other chain fault. A node never overwrites what it has applied.
func (n *Node) handleSnap(m Message) {
	switch n.state {
	case Candidate, PreCandidate:
		n.becomeFollower(m.Term, m.From)
	case Leader:
		return
	}
	n.leader = m.From
	n.electionElapsed = 0

	resp := Message{Type: MsgAppResp, To: m.From, Term: n.term, ReadRound: m.ReadRound}
	s := m.Snap
	if s.Index <= n.commit {
		resp.Success, resp.MatchIndex = true, n.commit
		n.send(resp)
		return
	}
	if t, ok := n.log.term(s.Index); ok && t == s.Term {
		if n.log.hash(s.Index) != s.Hash {
			n.chainRejects++
			resp.ChainFault = true
			n.send(resp)
			return
		}
		n.commit = s.Index
		resp.Success, resp.MatchIndex = true, s.Index
		n.send(resp)
		return
	}
	n.log.reset(s)
	n.snap = Snapshot{Index: s.Index, Term: s.Term, Hash: s.Hash, Meta: append([]byte(nil), s.Meta...)}
	n.commit, n.applied = s.Index, s.Index
	adopted := n.snap
	n.adopted = &adopted
	resp.Success, resp.MatchIndex = true, s.Index
	n.send(resp)
}

func (n *Node) handleAppResp(m Message) {
	if n.state != Leader {
		return
	}
	p := n.peerIndex(m.From)
	n.lastHeard[p] = n.now
	if m.ReadRound != 0 {
		n.ackRound(p, m.ReadRound) // any reply in our term shows the sender accepts us as leader
	}
	if m.ChainFault {
		return // the follower refused our data; retrying the same bytes is futile
	}
	if m.Success {
		if m.MatchIndex > n.log.lastIndex() {
			return
		}
		if m.MatchIndex > n.match[p] {
			n.match[p] = m.MatchIndex
		}
		if n.next[p] < m.MatchIndex+1 {
			n.next[p] = m.MatchIndex + 1
		}
		// Only an answer that covers the outstanding batch releases it. The
		// answer to a heartbeat, or to an earlier batch, leaves it in place, so
		// neither starts a second chain of batches.
		if m.MatchIndex >= n.inflight[p] {
			n.inflight[p] = 0
		}
		n.maybeCommit()
		if n.next[p] <= n.log.lastIndex() && !n.outstanding(p) {
			n.sendAppend(p)
		}
		return
	}
	// Rejected: jump back using the follower's hint. If we have entries from the
	// follower's conflicting term, resume just after our last one; otherwise
	// resume at the start of that term on the follower.
	next := m.ConflictIndex
	if m.ConflictTerm != 0 {
		if i, ok := n.log.lastIndexOfTerm(m.ConflictTerm); ok {
			next = i + 1
		}
	}
	next = maxU64(next, maxU64(n.match[p]+1, 1))
	if next >= n.next[p] {
		return // stale or duplicate rejection: we already moved past it
	}
	n.next[p] = next
	n.inflight[p] = 0 // whatever was outstanding started in the wrong place
	n.sendAppend(p)
}

// maybeCommit advances commitIndex to the highest index stored on a quorum,
// but only if that entry is from the current term (section 5.4.2, Figure 8).
func (n *Node) maybeCommit() {
	ms := append([]uint64(nil), n.match...)
	sort.Slice(ms, func(i, j int) bool { return ms[i] > ms[j] })
	q := ms[n.quorum()-1]
	if q <= n.commit {
		return
	}
	if t, _ := n.log.term(q); t != n.term {
		return
	}
	n.commit = q
	// Followers are told of the new commit index right away instead of at the
	// next heartbeat; one with a batch outstanding learns it from the next
	// message it gets. Reads may have been waiting for the first commit of the
	// term, and their round needs a message to every peer.
	if n.startRound() {
		n.broadcastHeartbeat()
	} else {
		n.broadcastAppend()
	}
}

// broadcastHeartbeat sends every peer an AppendEntries: the entries it is
// missing, or none while a batch to it is outstanding. It covers anything
// Propose owed, so it clears appendDue.
func (n *Node) broadcastHeartbeat() {
	n.appendDue = false
	for i := range n.peers {
		if i != n.self {
			n.sendAppend(i)
		}
	}
}

// broadcastAppend is broadcastHeartbeat for when there is nothing to say to a
// peer that already has a batch outstanding: it is left out.
func (n *Node) broadcastAppend() {
	n.appendDue = false
	for i := range n.peers {
		if i != n.self && !n.outstanding(i) {
			n.sendAppend(i)
		}
	}
}

// outstanding reports whether a batch of entries to peers[p] is still waiting
// for its answer and is not yet old enough to be taken for lost.
func (n *Node) outstanding(p int) bool {
	return n.inflight[p] != 0 && n.now-n.sentAt[p] < uint64(resendHeartbeats*n.cfg.HeartbeatTick)
}

// sendAppend sends peers[p] the entries from next[p], up to MaxEntriesPerMsg,
// and records them as outstanding. While a batch is already outstanding it
// sends a heartbeat instead: no entries, placed after the last entry the peer
// is known to hold, so that the peer accepts it whether or not the batch has
// arrived.
func (n *Node) sendAppend(p int) {
	prev := n.next[p] - 1
	var round uint64
	if n.round != nil {
		round = n.round.seq
	}
	if prev < n.log.offset {
		// The entry before the one this peer needs was compacted away: send the
		// snapshot. The host moves the entries; the answer carries the index
		// the peer reached.
		n.inflight[p] = 0
		n.send(Message{Type: MsgSnap, To: n.peers[p], Term: n.term, ReadRound: round, Snap: n.snap})
		return
	}
	var entries []Entry
	if n.outstanding(p) {
		// The leader cannot describe an entry below its offset. A peer that
		// does not hold the one at the offset rejects this and gets the
		// snapshot.
		prev = maxU64(n.match[p], n.log.offset)
	} else {
		hi := minU64(n.log.lastIndex()+1, n.next[p]+uint64(n.cfg.MaxEntriesPerMsg))
		entries = n.log.slice(n.next[p], hi)
		n.inflight[p] = 0
		if len(entries) > 0 {
			n.inflight[p], n.sentAt[p] = entries[len(entries)-1].Index, n.now
		}
	}
	prevTerm, _ := n.log.term(prev)
	n.send(Message{
		Type: MsgApp, To: n.peers[p], Term: n.term, ReadRound: round,
		PrevLogIndex: prev, PrevLogTerm: prevTerm, PrevHash: n.log.hash(prev),
		Entries: entries, LeaderCommit: n.commit,
	})
}

func minU64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
