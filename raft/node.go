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
)

// State is a node's role.
type State uint8

// Roles from Figure 2.
const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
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
}

// Restored is the persisted state a node boots from. The zero value is a fresh
// node.
type Restored struct {
	HardState HardState
	Entries   []Entry // log entries starting at index 1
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
	// ChainRejects counts AppendEntries this node refused because the hash
	// chain did not verify. It stays zero unless something is tampered with.
	ChainRejects int
}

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

	votes []bool   // candidate: votes[i] is peers[i]'s grant
	next  []uint64 // leader: next index to send to peers[i]
	match []uint64 // leader: highest index known replicated on peers[i]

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
	if tamper := Verify(r.Entries); tamper != nil {
		return nil, tamper
	}
	n := &Node{
		cfg:       cfg,
		id:        cfg.ID,
		peers:     peers,
		self:      self,
		term:      r.HardState.Term,
		votedFor:  r.HardState.VotedFor,
		log:       newLog(r.Entries),
		persisted: r.HardState,
	}
	n.becomeFollower(n.term, 0)
	return n, nil
}

// Status returns a snapshot of the node.
func (n *Node) Status() Status {
	return Status{
		ID: n.id, Term: n.term, State: n.state, Leader: n.leader,
		Commit: n.commit, Applied: n.applied, LastIndex: n.log.lastIndex(),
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
	if n.state == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatTick {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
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
	n.broadcastAppend()
	return e.Index, e.Term, nil
}

// Step feeds one received message to the node.
func (n *Node) Step(m Message) {
	if m.To != n.id || m.From == n.id || n.peerIndex(m.From) < 0 {
		return
	}
	switch {
	case m.Term > n.term:
		// A newer term always wins: adopt it and fall back to follower.
		lead := ID(0)
		if m.Type == MsgApp {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
	case m.Term < n.term:
		// Stale sender. Requests get a reply carrying our term so the sender
		// steps down; stale responses are dropped.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Term: n.term})
		case MsgApp:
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
	case MsgAppResp:
		n.handleAppResp(m)
	}
}

// HasReady reports whether Ready would return anything.
func (n *Node) HasReady() bool {
	return len(n.msgs) > 0 || n.log.unstable != 0 || n.commit > n.applied || n.hardState() != n.persisted
}

// Ready drains the node's pending output. See the Ready type for the contract.
func (n *Node) Ready() Ready {
	var rd Ready
	if hs := n.hardState(); hs != n.persisted {
		rd.HardState = &hs
		n.persisted = hs
	}
	rd.Entries = n.log.takeUnstable()
	rd.Messages, n.msgs = n.msgs, nil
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
	n.votes, n.next, n.match = nil, nil, nil
	n.resetElectionTimer()
}

// campaign starts an election: bump the term, vote for self, ask everyone else.
func (n *Node) campaign() {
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
	n.next = make([]uint64, len(n.peers))
	n.match = make([]uint64, len(n.peers))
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
	// The candidate's log must be at least as up to date as ours: higher last
	// term wins, and on equal terms the longer log wins (section 5.4.1).
	upToDate := m.LastLogTerm > n.log.lastTerm() ||
		(m.LastLogTerm == n.log.lastTerm() && m.LastLogIndex >= n.log.lastIndex())
	grant := canVote && upToDate
	if grant {
		n.votedFor = m.From
		n.electionElapsed = 0
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Term: n.term, Granted: grant})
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
	case Candidate:
		n.becomeFollower(m.Term, m.From) // a leader exists for our term
	case Leader:
		return // two leaders in one term cannot happen
	}
	n.leader = m.From
	n.electionElapsed = 0

	resp := Message{Type: MsgAppResp, To: m.From, Term: n.term}
	last := n.log.lastIndex()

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

func (n *Node) handleAppResp(m Message) {
	if n.state != Leader {
		return
	}
	p := n.peerIndex(m.From)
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
		n.maybeCommit()
		if n.next[p] <= n.log.lastIndex() {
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
	n.broadcastAppend() // tell followers right away instead of at the next heartbeat
}

func (n *Node) broadcastAppend() {
	for i := range n.peers {
		if i != n.self {
			n.sendAppend(i)
		}
	}
}

func (n *Node) sendAppend(p int) {
	prev := n.next[p] - 1
	prevTerm, _ := n.log.term(prev)
	hi := minU64(n.log.lastIndex()+1, n.next[p]+uint64(n.cfg.MaxEntriesPerMsg))
	n.send(Message{
		Type: MsgApp, To: n.peers[p], Term: n.term,
		PrevLogIndex: prev, PrevLogTerm: prevTerm, PrevHash: n.log.hash(prev),
		Entries: n.log.slice(n.next[p], hi), LeaderCommit: n.commit,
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
