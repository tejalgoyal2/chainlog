package sim

import (
	"fmt"

	"github.com/tejalgoyal2/chainlog/raft"
)

// Violation is a broken invariant, with enough detail to start debugging.
type Violation struct {
	Invariant string
	At        Time
	Detail    string
}

func (v *Violation) Error() string {
	return fmt.Sprintf("%s violated at t=%d: %s", v.Invariant, v.At, v.Detail)
}

// Invariant names, as they appear in failures and BUGS.md.
const (
	InvElectionSafety   = "Election Safety"
	InvLogMatching      = "Log Matching"
	InvLeaderComplete   = "Leader Completeness"
	InvStateMachine     = "State Machine Safety"
	InvHashChain        = "Hash-chain validity"
	InvNoLostWrites     = "No lost acknowledged writes"
	InvLiveness         = "Liveness after heal"
	InvHostContract     = "Host contract"
	InvChainRejectNoOp  = "No spurious chain rejection"
	InvLogTermMonotonic = "Log term monotonicity"
	InvPanic            = "Panic"

	// Snapshots and the audit store.
	InvStoreChain       = "Audit store hash-chain validity"
	InvSnapshotAgrees   = "Snapshots and logs agree with the committed history"
	InvSnapshotMeta     = "Snapshot meta matches the state it describes"
	InvSnapshotChain    = "Snapshot transfer joins the receiver's chain"
	InvAppliedBackwards = "Applied index never goes backwards across a restart"
)

func viol(inv, format string, args ...any) *Violation {
	return &Violation{Invariant: inv, Detail: fmt.Sprintf(format, args...)}
}

// commitRec remembers a committed entry the first time any node commits it.
type commitRec struct {
	hash raft.Hash
	// term is the term of the node that first advanced its commit index over
	// the entry: the leader's term when the quorum formed. This is the "term in
	// which the entry was committed" that Leader Completeness talks about.
	term uint64
}

// leaderView is a current leader and its persisted log.
type leaderView struct {
	id   raft.ID
	term uint64
	log  []raft.Entry
}

// checker holds the global state that the safety properties need: facts no
// single node can see. All lookups are by slice index, never by map iteration.
type checker struct {
	leaderOf  []raft.ID   // leaderOf[term]: who led that term (0 = nobody yet)
	committed []commitRec // committed[i-1]: first committed entry at index i
	applied   []raft.Hash // applied[i-1]: the entry every node applied at index i
}

// observeLeader runs when a node becomes leader of term, holding log.
//
// Election Safety: at most one leader per term.
// Leader Completeness: the new leader holds every entry committed in an
// earlier term.
func (c *checker) observeLeader(id raft.ID, term uint64, log []raft.Entry) *Violation {
	for uint64(len(c.leaderOf)) <= term {
		c.leaderOf = append(c.leaderOf, 0)
	}
	if prev := c.leaderOf[term]; prev != 0 && prev != id {
		return viol(InvElectionSafety, "nodes %d and %d both became leader of term %d", prev, id, term)
	}
	c.leaderOf[term] = id
	for i, rec := range c.committed {
		if rec.term < term && !holds(log, uint64(i+1), rec.hash) {
			return viol(InvLeaderComplete,
				"leader %d of term %d lacks index %d, committed in term %d", id, term, i+1, rec.term)
		}
	}
	return nil
}

// observeCommit runs when a node's commit index moves over indexes from..to
// (inclusive) in term, per its persisted log. leaders are all current leaders.
//
// It records each entry on first commit and requires every later commit of the
// same index to agree, and requires leaders of later terms to hold it.
func (c *checker) observeCommit(id raft.ID, term, from, to uint64, log []raft.Entry, leaders []leaderView) *Violation {
	if to > uint64(len(log)) {
		return viol(InvHostContract, "node %d committed index %d but its persisted log ends at %d", id, to, len(log))
	}
	for i := from; i <= to; i++ {
		e := log[i-1]
		switch {
		case i <= uint64(len(c.committed)):
			if c.committed[i-1].hash != e.Hash {
				return viol(InvStateMachine, "node %d committed a different entry at index %d than an earlier commit", id, i)
			}
		case i == uint64(len(c.committed))+1:
			c.committed = append(c.committed, commitRec{hash: e.Hash, term: term})
			for _, l := range leaders {
				if l.term > term && !holds(l.log, i, e.Hash) {
					return viol(InvLeaderComplete,
						"leader %d of term %d lacks index %d, committed in term %d", l.id, l.term, i, term)
				}
			}
		default:
			return viol(InvHostContract, "node %d committed index %d before index %d was committed anywhere", id, i, len(c.committed)+1)
		}
	}
	return nil
}

// observeApply runs when a node applies an entry to its state machine.
//
// State Machine Safety: no two nodes apply different entries at one index.
func (c *checker) observeApply(id raft.ID, e raft.Entry) *Violation {
	switch {
	case e.Index <= uint64(len(c.applied)):
		if c.applied[e.Index-1] != e.Hash {
			return viol(InvStateMachine, "node %d applied a different entry at index %d than another node", id, e.Index)
		}
	case e.Index == uint64(len(c.applied))+1:
		c.applied = append(c.applied, e.Hash)
	default:
		return viol(InvHostContract, "node %d applied index %d with only %d applied anywhere", id, e.Index, len(c.applied))
	}
	return nil
}

// observeAppend runs after node x's persisted log changed from index `from`
// onward. It checks the changed suffix for hash-chain validity and term
// monotonicity, and for Log Matching against every other node's log.
//
// Log Matching says equal (index, term) implies identical prefixes. Because the
// chain has just been verified, equal hashes at an index imply equal prefixes,
// so comparing hashes at the changed indexes is enough here. checkLogsFull
// repeats the check without that shortcut.
func (c *checker) observeAppend(x int, logs [][]raft.Entry, from uint64) *Violation {
	lx := logs[x]
	var prev raft.Hash
	var prevTerm uint64
	if from > 1 {
		prev, prevTerm = lx[from-2].Hash, lx[from-2].Term
	}
	if bad := raft.VerifyFrom(prev, from, lx[from-1:]); bad != nil {
		return viol(InvHashChain, "node %d log: %v", x+1, bad)
	}
	for j := from; j <= uint64(len(lx)); j++ {
		if lx[j-1].Term < prevTerm {
			return viol(InvLogTermMonotonic, "node %d: term drops from %d to %d at index %d", x+1, prevTerm, lx[j-1].Term, j)
		}
		prevTerm = lx[j-1].Term
	}
	for y, ly := range logs {
		if y == x {
			continue
		}
		hi := uint64(len(lx))
		if uint64(len(ly)) < hi {
			hi = uint64(len(ly))
		}
		for j := from; j <= hi; j++ {
			if lx[j-1].Term == ly[j-1].Term && lx[j-1].Hash != ly[j-1].Hash {
				return viol(InvLogMatching, "nodes %d and %d both hold term %d at index %d but with different entries", x+1, y+1, lx[j-1].Term, j)
			}
		}
	}
	return nil
}

// checkLogsFull re-verifies every log end to end and compares every pair of
// logs entry by entry (term, payload and hashes), without relying on the hash
// shortcut used incrementally.
func checkLogsFull(logs [][]raft.Entry) *Violation {
	for x, l := range logs {
		if bad := raft.Verify(l); bad != nil {
			return viol(InvHashChain, "node %d log: %v", x+1, bad)
		}
	}
	for x := range logs {
		for y := x + 1; y < len(logs); y++ {
			if v := compareLogs(x, y, logs[x], logs[y]); v != nil {
				return v
			}
		}
	}
	return nil
}

func compareLogs(x, y int, a, b []raft.Entry) *Violation {
	hi := len(a)
	if len(b) < hi {
		hi = len(b)
	}
	// Find the highest index where the two logs agree on term.
	match := 0
	for j := hi; j >= 1; j-- {
		if a[j-1].Term == b[j-1].Term {
			match = j
			break
		}
	}
	for j := 1; j <= match; j++ {
		ea, eb := a[j-1], b[j-1]
		if ea.Term != eb.Term || ea.Hash != eb.Hash || ea.PrevHash != eb.PrevHash || string(ea.Data) != string(eb.Data) {
			return viol(InvLogMatching, "nodes %d and %d agree on (index %d, term %d) but differ at index %d", x+1, y+1, match, a[match-1].Term, j)
		}
	}
	return nil
}

// holds reports whether log contains the entry with this hash at index i.
func holds(log []raft.Entry, i uint64, h raft.Hash) bool {
	return i <= uint64(len(log)) && log[i-1].Hash == h
}
