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
//
// It also keeps one session record per client, which is what makes a client's
// retry safe. A session is the client's latest sequence number and where that
// request landed in the log. Duplicates are decided here, at apply time, from
// log order alone, so every replica, and a replica replaying its log after a
// restart, reaches the same decision without any extra replicated state.
type auditLog struct {
	ents     []raft.Entry // ents[i] is index i+1
	sessions map[uint64]session
	dups     uint64 // entries that repeated a request already applied
}

// session is the latest request applied for one client id.
type session struct {
	seq   uint64
	entry raft.Entry // where that request landed; Data is not kept
}

// outcome says what applying an entry meant for the client that sent it.
type outcome int

const (
	fresh     outcome = iota // the request's first appearance: it takes effect
	duplicate                // the same (client, seq) as the latest: already applied
	stale                    // an older seq than the client's latest: superseded
)

// apply appends the next committed entry and classifies it. A restart replays
// the committed log into a fresh auditLog, so entries always arrive
// contiguously from index 1; a gap or repeat means the host broke the Ready
// contract.
//
// A duplicate or stale entry is still stored: the hash chain and the index
// numbering are the raft log's, and an audit log must not hide what was
// proposed. It is counted, and it never changes the session, so the client's
// answer stays the first entry. orig is that first entry when the outcome is
// duplicate.
func (a *auditLog) apply(e raft.Entry) (o outcome, orig raft.Entry, err error) {
	if want := uint64(len(a.ents)) + 1; e.Index != want {
		return fresh, raft.Entry{}, fmt.Errorf("node: applied index %d, want %d", e.Index, want)
	}
	a.ents = append(a.ents, e)
	client, seq, _, ok := decodePayload(e.Data)
	if !ok || client == 0 {
		return fresh, raft.Entry{}, nil
	}
	s, seen := a.sessions[client]
	switch {
	case !seen || seq > s.seq:
		if a.sessions == nil {
			a.sessions = make(map[uint64]session)
		}
		a.sessions[client] = session{seq: seq, entry: raft.Entry{Index: e.Index, Term: e.Term, Hash: e.Hash}}
		return fresh, raft.Entry{}, nil
	case seq == s.seq:
		a.dups++
		return duplicate, s.entry, nil
	default:
		a.dups++
		return stale, raft.Entry{}, nil
	}
}

// replay returns the stored answer for a request already applied, without
// touching the log: the original entry for the client's latest sequence number,
// or stale for an older one. ok is false when the request is new.
func (a *auditLog) replay(client, seq uint64) (o outcome, orig raft.Entry, ok bool) {
	s, seen := a.sessions[client]
	switch {
	case client == 0 || !seen || seq > s.seq:
		return fresh, raft.Entry{}, false
	case seq == s.seq:
		return duplicate, s.entry, true
	default:
		return stale, raft.Entry{}, true
	}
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
