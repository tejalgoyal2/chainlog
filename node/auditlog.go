package node

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/store"
)

// auditLog is the state machine: the applied prefix of the replicated log. The
// entries live in the audit store, which keeps every one for good, and the
// auditLog adds the session table on top. It is touched only by the node's
// goroutine, so it needs no lock of its own; the store is safe for readers on
// other goroutines.
//
// Raft no-ops are kept. They occupy an index and sit in the hash chain, so
// dropping them would leave the chain unverifiable and make an index here
// differ from the same index in the Raft log.
//
// It also keeps one session record per client, which is what makes a client's
// retry safe. A session is the client's latest sequence number and where that
// request landed in the log. Duplicates are decided here, at apply time, from
// log order alone, so every replica, and a replica rebuilding the table from its
// store after a restart, reaches the same decision without any extra replicated
// state.
type auditLog struct {
	st       store.Store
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
	ingested                 // the store already held the entry, brought by a snapshot transfer
)

// rebuild reads the whole store once and rebuilds the session table from it.
func (a *auditLog) rebuild() error {
	a.sessions, a.dups = nil, 0
	for from := uint64(1); from <= a.st.Len(); {
		ents, err := a.st.Read(from, 4096)
		if err != nil {
			return err
		}
		if len(ents) == 0 {
			return fmt.Errorf("node: the store ends early at index %d", from)
		}
		for _, e := range ents {
			a.track(e)
		}
		from += uint64(len(ents))
	}
	return nil
}

// apply appends the next committed entry to the store and classifies it. Entries
// arrive contiguously; a gap or repeat means the host broke the Ready contract.
// The one exception is an entry the store already holds because a snapshot
// transfer brought it ahead of raft: it is checked against the store and
// reported as ingested.
//
// A duplicate or stale entry is still stored: the hash chain and the index
// numbering are the raft log's, and an audit log must not hide what was
// proposed. It is counted, and it never changes the session, so the client's
// answer stays the first entry. orig is that first entry when the outcome is
// duplicate.
func (a *auditLog) apply(e raft.Entry) (o outcome, orig raft.Entry, err error) {
	if have := a.st.Len(); e.Index <= have {
		held, err := a.st.Read(e.Index, 1)
		if err != nil {
			return fresh, raft.Entry{}, err
		}
		if len(held) != 1 || held[0].Hash != e.Hash {
			return fresh, raft.Entry{}, fmt.Errorf("node: raft delivered index %d, which the store holds as a different entry", e.Index)
		}
		return ingested, raft.Entry{}, nil
	}
	if err := a.st.Append(e); err != nil {
		return fresh, raft.Entry{}, fmt.Errorf("node: applied index %d: %w", e.Index, err)
	}
	o, orig = a.track(e)
	return o, orig, nil
}

// track updates the session table for an entry the store holds.
func (a *auditLog) track(e raft.Entry) (outcome, raft.Entry) {
	client, seq, _, ok := decodePayload(e.Data)
	if !ok || client == 0 {
		return fresh, raft.Entry{}
	}
	s, seen := a.sessions[client]
	switch {
	case !seen || seq > s.seq:
		if a.sessions == nil {
			a.sessions = make(map[uint64]session)
		}
		a.sessions[client] = session{seq: seq, entry: raft.Entry{Index: e.Index, Term: e.Term, Hash: e.Hash}}
		return fresh, raft.Entry{}
	case seq == s.seq:
		a.dups++
		return duplicate, s.entry
	default:
		a.dups++
		return stale, raft.Entry{}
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
func (a *auditLog) length() uint64 { return a.st.Len() }

// head is the hash of the last applied entry, or the zero hash when empty.
func (a *auditLog) head() raft.Hash { return a.st.Head() }

// sessionRecord is one client's session on the wire: client id, sequence number,
// then the index, term and hash of the entry that held the request.
const sessionRecord = 8 + 8 + 8 + 8 + 32

// encodeSessions is the session table as snapshot meta, ordered by client id so
// that two nodes with the same table produce the same bytes.
func (a *auditLog) encodeSessions() []byte {
	ids := make([]uint64, 0, len(a.sessions))
	for id := range a.sessions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	b := make([]byte, 0, len(ids)*sessionRecord)
	for _, id := range ids {
		s := a.sessions[id]
		b = binary.BigEndian.AppendUint64(b, id)
		b = binary.BigEndian.AppendUint64(b, s.seq)
		b = binary.BigEndian.AppendUint64(b, s.entry.Index)
		b = binary.BigEndian.AppendUint64(b, s.entry.Term)
		b = append(b, s.entry.Hash[:]...)
	}
	return b
}

// sessionsMatch reports whether meta describes the session table as it is now.
func (a *auditLog) sessionsMatch(meta []byte) bool { return bytes.Equal(a.encodeSessions(), meta) }
