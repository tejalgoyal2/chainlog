package node

import (
	"fmt"

	"github.com/tejalgoyal2/chainlog/raft"
)

// auditLog is the state machine: the applied prefix of the replicated log,
// kept in memory as (index, term, hash, payload) records. It is touched only
// by the node's goroutine, so it needs no lock.
//
// Raft no-ops are kept. They occupy an index and sit in the hash chain, so
// dropping them would leave the chain unverifiable and make an index here
// differ from the same index in the Raft log.
type auditLog struct {
	ents []raft.Entry // ents[i] is index i+1
}

// apply appends the next committed entry. A restart replays the committed log
// into a fresh auditLog, so entries always arrive contiguously from index 1; a
// gap or repeat means the host broke the Ready contract.
func (a *auditLog) apply(e raft.Entry) error {
	if want := uint64(len(a.ents)) + 1; e.Index != want {
		return fmt.Errorf("node: applied index %d, want %d", e.Index, want)
	}
	a.ents = append(a.ents, e)
	return nil
}

// length is the number of applied entries, which is also the last applied index.
func (a *auditLog) length() uint64 { return uint64(len(a.ents)) }

// head is the hash of the last applied entry, or the zero hash when empty.
func (a *auditLog) head() raft.Hash {
	if len(a.ents) == 0 {
		return raft.Hash{}
	}
	return a.ents[len(a.ents)-1].Hash
}

// at returns the entry at index i (1-based).
func (a *auditLog) at(i uint64) (raft.Entry, bool) {
	if i == 0 || i > a.length() {
		return raft.Entry{}, false
	}
	return a.ents[i-1], true
}
