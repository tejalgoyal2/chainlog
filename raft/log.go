package raft

import "fmt"

// raftLog is the node's in-memory log. ents[0] is a sentinel for the entry at
// index offset: it keeps that entry's term and hash and nothing else, which is
// all the log-matching check and the hash chain need from the entries below the
// first one held. Real entries live at ents[index-offset]. A node that has
// never compacted has offset 0, and the sentinel is "index 0": term 0 and the
// zero hash, which every real entry chains from.
//
// Entries at or below offset are gone from memory. They are committed, so they
// are safe to drop, and the host keeps them elsewhere (see Node.Compact).
//
// unstable tracks the lowest index modified since the host last drained Ready,
// so the host can persist exactly the changed suffix.
type raftLog struct {
	offset   uint64
	ents     []Entry
	unstable uint64 // 0 means nothing changed
}

// newLog builds a log from persisted entries, which must already be verified.
// snap is the entry just below them: its Index, Term and Hash become the
// sentinel.
func newLog(snap Snapshot, persisted []Entry) *raftLog {
	ents := make([]Entry, 1, len(persisted)+1)
	ents[0] = Entry{Index: snap.Index, Term: snap.Term, Hash: snap.Hash}
	ents = append(ents, persisted...)
	return &raftLog{offset: snap.Index, ents: ents}
}

func (l *raftLog) firstIndex() uint64 { return l.offset + 1 }
func (l *raftLog) lastIndex() uint64  { return l.offset + uint64(len(l.ents)-1) }
func (l *raftLog) lastTerm() uint64   { return l.ents[len(l.ents)-1].Term }

// term returns the term at index i; ok is false below the sentinel (compacted
// away) and past the end of the log.
func (l *raftLog) term(i uint64) (uint64, bool) {
	if i < l.offset || i > l.lastIndex() {
		return 0, false
	}
	return l.ents[i-l.offset].Term, true
}

// hash returns the hash of the entry at i, which must be at or above offset
// (the zero hash for index 0).
func (l *raftLog) hash(i uint64) Hash { return l.ents[i-l.offset].Hash }

// slice copies entries [lo, hi), with lo above offset. Copies keep messages and
// Ready from aliasing the log's backing array, which later truncation would
// overwrite.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	if lo <= l.offset || hi > l.lastIndex()+1 {
		// A slice past the end would otherwise read whatever the backing array
		// still holds there, and a slice below the sentinel would read entries
		// that were compacted.
		panic(fmt.Sprintf("raft: log slice [%d,%d) is outside the entries held, %d to %d", lo, hi, l.firstIndex(), l.lastIndex()))
	}
	return append([]Entry(nil), l.ents[lo-l.offset:hi-l.offset]...)
}

// appendNew creates and appends a leader-side entry, chaining it to the tail.
func (l *raftLog) appendNew(term uint64, data []byte) Entry {
	idx := l.lastIndex() + 1
	e := NewEntry(l.ents[len(l.ents)-1].Hash, term, idx, data)
	l.ents = append(l.ents, e)
	l.markChanged(idx)
	return e
}

// truncateAfter drops every entry past index i, which must be at or above offset.
func (l *raftLog) truncateAfter(i uint64) {
	l.ents = l.ents[:i-l.offset+1]
}

// compact drops every entry up to and including index i, which becomes the
// sentinel. i must be at or above offset and at most lastIndex.
func (l *raftLog) compact(i uint64) {
	rest := l.ents[i-l.offset+1:]
	ents := make([]Entry, 1, len(rest)+1)
	ents[0] = Entry{Index: i, Term: l.ents[i-l.offset].Term, Hash: l.ents[i-l.offset].Hash}
	l.ents = append(ents, rest...)
	l.offset = i
}

// reset throws the whole log away and starts it empty after the entry snap
// describes. It is what installing a snapshot does to a log that does not
// contain the snapshot's last entry.
func (l *raftLog) reset(snap Snapshot) {
	l.ents = []Entry{{Index: snap.Index, Term: snap.Term, Hash: snap.Hash}}
	l.offset = snap.Index
	l.unstable = 0
}

// appendEntries appends already-verified entries at the tail.
func (l *raftLog) appendEntries(es []Entry) {
	if len(es) == 0 {
		return
	}
	l.ents = append(l.ents, es...)
	l.markChanged(es[0].Index)
}

func (l *raftLog) markChanged(i uint64) {
	if l.unstable == 0 || i < l.unstable {
		l.unstable = i
	}
}

// takeUnstable returns the changed suffix and clears the marker.
func (l *raftLog) takeUnstable() []Entry {
	if l.unstable == 0 {
		return nil
	}
	from := l.unstable
	l.unstable = 0
	return l.slice(from, l.lastIndex()+1)
}

// findConflict compares incoming entries, all above offset, with the log. It
// returns the offset into es of the first entry that is missing or has a
// different term (the point from which the log must be replaced), or -1 if
// every entry is already present.
//
// fault is true when an entry has the same index and term as ours but a
// different hash. Raft guarantees that cannot happen between honest nodes, so
// it is evidence of tampering and the batch is refused instead of overwriting.
func (l *raftLog) findConflict(es []Entry) (offset int, fault bool) {
	for i := range es {
		t, ok := l.term(es[i].Index)
		if !ok || t != es[i].Term {
			return i, false
		}
		if l.hash(es[i].Index) != es[i].Hash {
			return -1, true
		}
	}
	return -1, false
}

// firstIndexOfTerm returns the lowest index held in the log that shares the
// term of entry i, which is at least firstIndex.
func (l *raftLog) firstIndexOfTerm(i uint64) uint64 {
	t := l.ents[i-l.offset].Term
	for i > l.firstIndex() && l.ents[i-1-l.offset].Term == t {
		i--
	}
	return i
}

// lastIndexOfTerm returns the highest index holding term t. The sentinel
// counts: it is a real entry whose position and term are known.
func (l *raftLog) lastIndexOfTerm(t uint64) (uint64, bool) {
	for i := l.lastIndex(); i >= l.offset && i >= 1; i-- {
		switch {
		case l.ents[i-l.offset].Term == t:
			return i, true
		case l.ents[i-l.offset].Term < t:
			return 0, false
		}
	}
	return 0, false
}
