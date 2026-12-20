// Package raft is a deterministic Raft state machine with a tamper-evident,
// hash-chained log.
//
// The core owns no goroutines, clocks, sockets, disks or random sources. A host
// (the simulator in package sim today, a gRPC server later) drives it with
// Tick, Step and Propose, then drains Ready to learn what to persist, send and
// apply. Because every input is an explicit call, a run is a pure function of
// its inputs, which is what makes deterministic simulation testing possible.
package raft

// ID identifies a node. Zero means "none".
type ID uint64

// Hash is a SHA-256 digest.
type Hash [32]byte

// Entry is one log record. Index and Term place it in the Raft log; PrevHash
// and Hash link it into the tamper-evident chain (see chain.go).
//
// An entry with empty Data is a no-op: a new leader appends one so it can
// commit entries from earlier terms (Raft paper, section 5.4.2).
type Entry struct {
	Index    uint64
	Term     uint64
	Data     []byte
	PrevHash Hash
	Hash     Hash
}

// Snapshot describes the committed prefix of the log, up to and including the
// entry at Index, that a node no longer keeps in its Raft log. Term and Hash are
// that entry's, which is what the entries after it chain from and are matched
// against. Meta is opaque to the core: the host puts what its state machine
// needs there (the session table) and gets it back on every node that installs
// the snapshot. The entries themselves live in the host's store; the core never
// sees them.
type Snapshot struct {
	Index uint64
	Term  uint64
	Hash  Hash
	Meta  []byte
}

// IsNoop reports whether the entry carries no client command.
func (e Entry) IsNoop() bool { return len(e.Data) == 0 }

// HardState is the part of the node that must survive a crash: currentTerm and
// votedFor from Figure 2 of the paper. The log is the third persistent piece.
type HardState struct {
	Term     uint64
	VotedFor ID
}

// MsgType is the kind of an RPC message.
type MsgType uint8

// Message types: the two RPCs of the paper, each with its response, and the
// pre-vote request and response (dissertation section 9.6), and MsgSnap, which
// tells a follower the log it needs has been compacted (section 7).
const (
	MsgVote MsgType = iota + 1
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgPreVote
	MsgPreVoteResp
	MsgSnap
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResp:
		return "PreVoteResp"
	case MsgSnap:
		return "Snap"
	}
	return "?"
}

// Message is the single wire type for every message. Fields are
// grouped by the message that uses them.
type Message struct {
	Type MsgType
	From ID
	To   ID
	Term uint64

	// MsgVote (RequestVote) and MsgPreVote. A pre-vote carries the term the
	// sender would campaign in, which is one more than its own.
	LastLogIndex uint64
	LastLogTerm  uint64

	// MsgApp (AppendEntries).
	PrevLogIndex uint64
	PrevLogTerm  uint64
	PrevHash     Hash // hash of the entry at PrevLogIndex
	Entries      []Entry
	LeaderCommit uint64

	// MsgSnap. The leader no longer holds the entries this follower needs, so
	// it describes the compacted prefix instead. The host must have the entries
	// up to Snap.Index in its store, and the chain from them verified, before it
	// steps a MsgSnap into the core: the core checks only the log. Success or
	// not, the answer is a MsgAppResp.
	Snap Snapshot

	// MsgVoteResp and MsgPreVoteResp. A granted pre-vote carries the term it
	// was asked about; a refused one carries the refuser's own term.
	Granted bool

	// MsgAppResp.
	Success    bool
	MatchIndex uint64 // on success: highest index known to match the leader
	// On a log-consistency rejection the follower reports where the leader
	// should resume, so backtracking skips a whole term per round trip
	// instead of one entry (paper section 5.3).
	ConflictIndex uint64
	ConflictTerm  uint64 // 0 when the follower's log was simply too short
	// ChainFault is set when the follower refused the entries because the hash
	// chain did not verify, as opposed to an ordinary log mismatch.
	ChainFault bool

	// ReadRound is set on both MsgApp and MsgAppResp. It is non-zero while the
	// leader is confirming its leadership for ReadIndex (see Node.ReadIndex); a
	// follower copies it into its reply, which proves it accepted the sender as
	// leader of Term after the round began. An ordinary heartbeat carries zero.
	ReadRound uint64
}

// ReadState says a read may be served: once the host has applied entries up to
// and including Index, the state machine reflects every write that completed
// before the read was requested. Ctx is the value passed to Node.ReadIndex.
type ReadState struct {
	Index uint64
	Ctx   []byte
}

// Ready is everything the host must act on after driving the node. The host
// must, in this order: persist HardState and Entries, send Messages, apply
// CommittedEntries. It must do so before the next Step, Tick or Propose; the
// node counts its own log as durable the moment it is in Ready.
type Ready struct {
	// HardState is non-nil when term or vote changed since the last Ready.
	HardState *HardState
	// Entries replace the stored log from Entries[0].Index onward: truncate the
	// stored log to Entries[0].Index-1, then append Entries. Empty if unchanged.
	Entries []Entry
	// Messages go to the peers named in To.
	Messages []Message
	// CommittedEntries are newly committed, in order, ready for the state
	// machine. After a restart the host sees the whole committed log again.
	CommittedEntries []Entry
	// ReadStates are reads whose leadership check passed. Serve each once the
	// state machine has applied through ReadState.Index, which may be in this
	// same Ready (after CommittedEntries) or a later one. Reads the node could
	// not confirm are never reported: after losing leadership the host must
	// fail its outstanding reads itself (compare Status.Term and State).
	ReadStates []ReadState
	// Snapshot is non-nil when the node adopted a snapshot from the leader and
	// threw its log away: the entries up to Snapshot.Index are in the store and
	// the log starts right after. Persist it before Entries and before
	// Messages; the Entries of the same Ready follow it.
	Snapshot *Snapshot
}

// Empty reports whether the host has nothing to do.
func (r Ready) Empty() bool {
	return r.HardState == nil && len(r.Entries) == 0 && len(r.Messages) == 0 && len(r.CommittedEntries) == 0 && len(r.ReadStates) == 0 && r.Snapshot == nil
}
